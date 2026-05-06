use std::{future::Future, pin::Pin, sync::Arc};

use anyhow::Result;
use webrtc::{
    api::{media_engine::MediaEngine, setting_engine::SettingEngine, APIBuilder},
    data_channel::RTCDataChannel,
    ice::mdns::MulticastDnsMode,
    ice::network_type::NetworkType,
    ice_transport::{
        ice_candidate::{RTCIceCandidate, RTCIceCandidateInit},
        ice_candidate_pair::RTCIceCandidatePair,
        ice_credential_type::RTCIceCredentialType,
        ice_server::RTCIceServer,
    },
    peer_connection::{
        configuration::RTCConfiguration,
        peer_connection_state::RTCPeerConnectionState,
        policy::ice_transport_policy::RTCIceTransportPolicy,
        sdp::session_description::RTCSessionDescription,
        RTCPeerConnection,
    },
    rtp_transceiver::rtp_sender::RTCRtpSender,
    track::track_local::TrackLocal,
};

use crate::models::remote_desktop::IceServer;

type CallbackFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
type IceCandidateCallback =
    Arc<dyn Fn(RTCIceCandidateInit) -> CallbackFuture + Send + Sync + 'static>;
type ConnectionStateCallback =
    Arc<dyn Fn(RTCPeerConnectionState) -> CallbackFuture + Send + Sync + 'static>;
type SelectedCandidatePairCallback =
    Arc<dyn Fn(RTCIceCandidatePair) -> CallbackFuture + Send + Sync + 'static>;
type DataChannelCallback =
    Arc<dyn Fn(Arc<RTCDataChannel>) -> CallbackFuture + Send + Sync + 'static>;

#[derive(Clone, Default)]
pub struct PeerCallbacks {
    pub on_ice_candidate: Option<IceCandidateCallback>,
    pub on_connection_state_change: Option<ConnectionStateCallback>,
    pub on_selected_candidate_pair_change: Option<SelectedCandidatePairCallback>,
    pub on_data_channel: Option<DataChannelCallback>,
}

pub struct PeerManager {
    pub pc: Arc<RTCPeerConnection>,
}

impl PeerManager {
    pub async fn new_with_callbacks(
        ice_servers: Option<Vec<IceServer>>,
        callbacks: PeerCallbacks,
    ) -> Result<Self> {
        let mut media_engine = MediaEngine::default();
        media_engine.register_default_codecs()?;

        let mut rtc_ice_servers = vec![];

        if let Some(servers) = ice_servers {
            for s in servers {
                let urls = s
                    .urls
                    .into_iter()
                    .filter(|url| !url.to_ascii_lowercase().contains("transport=tcp"))
                    .collect::<Vec<_>>();

                if urls.is_empty() {
                    continue;
                }

                rtc_ice_servers.push(RTCIceServer {
                    urls,
                    username: s.username.unwrap_or_default(),
                    credential: s.credential.unwrap_or_default(),
                    credential_type: RTCIceCredentialType::Password,
                });
            }
        }

        let config = RTCConfiguration {
            ice_servers: rtc_ice_servers,
            ice_transport_policy: resolve_ice_transport_policy(),
            ..Default::default()
        };

        let mut setting_engine = SettingEngine::default();
        setting_engine.set_ice_multicast_dns_mode(MulticastDnsMode::QueryOnly);
        if filter_virtual_interfaces_enabled() {
            setting_engine.set_interface_filter(Box::new(|name: &str| {
                !is_virtual_interface_name(name)
            }));
        }
        setting_engine.set_network_types(vec![NetworkType::Udp4, NetworkType::Tcp4]);

        let api = APIBuilder::new()
            .with_media_engine(media_engine)
            .with_setting_engine(setting_engine)
            .build();

        let pc = Arc::new(api.new_peer_connection(config).await?);
        Self::register_callbacks(&pc, callbacks);

        Ok(Self { pc })
    }

    fn register_callbacks(pc: &Arc<RTCPeerConnection>, callbacks: PeerCallbacks) {
        if let Some(on_ice_candidate) = callbacks.on_ice_candidate {
            pc.on_ice_candidate(Box::new(move |candidate: Option<RTCIceCandidate>| {
                let on_ice_candidate = Arc::clone(&on_ice_candidate);
                Box::pin(async move {
                    let Some(candidate) = candidate else {
                        return;
                    };

                    if let Ok(candidate) = candidate.to_json() {
                        on_ice_candidate(candidate).await;
                    }
                })
            }));
        }

        if let Some(on_connection_state_change) = callbacks.on_connection_state_change {
            pc.on_peer_connection_state_change(Box::new(move |state| {
                let on_connection_state_change = Arc::clone(&on_connection_state_change);
                Box::pin(async move {
                    on_connection_state_change(state).await;
                })
            }));
        }

        if let Some(on_selected_candidate_pair_change) = callbacks.on_selected_candidate_pair_change
        {
            let dtls_transport = pc.sctp().transport();
            let ice_transport = dtls_transport.ice_transport();
            ice_transport.on_selected_candidate_pair_change(Box::new(move |pair| {
                let on_selected_candidate_pair_change = Arc::clone(&on_selected_candidate_pair_change);
                Box::pin(async move {
                    on_selected_candidate_pair_change(pair).await;
                })
            }));
        }

        if let Some(on_data_channel) = callbacks.on_data_channel {
            pc.on_data_channel(Box::new(move |data_channel: Arc<RTCDataChannel>| {
                let on_data_channel = Arc::clone(&on_data_channel);
                Box::pin(async move {
                    on_data_channel(data_channel).await;
                })
            }));
        }
    }

    pub async fn set_remote_offer(&self, sdp: String) -> Result<()> {
        let offer = RTCSessionDescription::offer(sdp)?;
        self.pc.set_remote_description(offer).await?;
        Ok(())
    }

    pub async fn create_answer(&self) -> Result<RTCSessionDescription> {
        let answer = self.pc.create_answer(None).await?;
        self.pc.set_local_description(answer.clone()).await?;
        let local_description = self
            .pc
            .local_description()
            .await
            .ok_or_else(|| anyhow::anyhow!("local description is missing after set_local_description"))?;
        Ok(local_description)
    }

    pub async fn add_ice_candidate(
        &self,
        candidate: String,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u16>,
    ) -> Result<()> {
        self.pc
            .add_ice_candidate(webrtc::ice_transport::ice_candidate::RTCIceCandidateInit {
                candidate,
                sdp_mid,
                sdp_mline_index,
                username_fragment: None,
            })
            .await?;
        Ok(())
    }

    pub async fn attach_track(
        &self,
        track: Arc<dyn TrackLocal + Send + Sync>,
    ) -> Result<Arc<RTCRtpSender>> {
        let sender = self.pc.add_track(track).await?;
        Ok(sender)
    }

    pub async fn attach_video_track<T>(&self, track: Arc<T>) -> Result<Arc<RTCRtpSender>>
    where
        T: TrackLocal + Send + Sync + 'static,
    {
        self.attach_track(track).await
    }

    pub async fn close(&self) -> Result<()> {
        self.pc.close().await?;
        Ok(())
    }
}

fn resolve_ice_transport_policy() -> RTCIceTransportPolicy {
    let policy = std::env::var("AGENT_WEBRTC_ICE_POLICY")
        .ok()
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "all".to_string());

    match policy.as_str() {
        "all" => RTCIceTransportPolicy::All,
        _ => RTCIceTransportPolicy::Relay,
    }
}

fn filter_virtual_interfaces_enabled() -> bool {
    std::env::var("AGENT_WEBRTC_FILTER_VIRTUAL_INTERFACES")
        .ok()
        .map(|value| {
            let value = value.trim();
            !(value.eq_ignore_ascii_case("0")
                || value.eq_ignore_ascii_case("false")
                || value.eq_ignore_ascii_case("no"))
        })
        .unwrap_or(true)
}

fn is_virtual_interface_name(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name == "lo"
        || name.starts_with("docker")
        || name.starts_with("br-")
        || name.starts_with("veth")
        || name.starts_with("virbr")
        || name.starts_with("cni")
        || name.starts_with("flannel")
}

// Copyright ⓒ 2024-2026 Peter Morgan <peter.james.morgan@gmail.com>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use bytes::Bytes;
use reqwest::Client;
use serde::Deserialize;
use tansu_sans_io::{
    ConfigResource, ErrorCode, IsolationLevel, ListOffset, NULL_TOPIC_ID, ScramMechanism,
    add_partitions_to_txn_response::{AddPartitionsToTxnResult, AddPartitionsToTxnTopicResult},
    create_topics_request::CreatableTopic,
    delete_groups_response::DeletableGroupResult,
    delete_records_request::DeleteRecordsTopic,
    delete_records_response::DeleteRecordsTopicResult,
    describe_cluster_response::DescribeClusterBroker,
    describe_configs_response::DescribeConfigsResult,
    describe_topic_partitions_response::{
        DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
    },
    incremental_alter_configs_request::AlterConfigsResource,
    incremental_alter_configs_response::AlterConfigsResourceResponse,
    list_groups_response::ListedGroup,
    metadata_response::{MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic},
    record::deflated::Batch,
    txn_offset_commit_response::TxnOffsetCommitResponseTopic,
};
use tracing::{debug, instrument};
use url::Url;
use uuid::Uuid;

use crate::{
    BrokerRegistrationRequest, Error, GroupDetail, GroupDetailResponse, ListOffsetResponse,
    MetadataResponse, NamedGroupDetail, OffsetCommitRequest, OffsetStage, ProducerIdResponse,
    Result, ScramCredential, Storage, TopicId, Topition, TxnAddPartitionsRequest,
    TxnAddPartitionsResponse, TxnOffsetCommitRequest, UpdateError, Version,
};

// Slack API response types

#[derive(Debug, Deserialize)]
struct SlackResponse {
    ok: bool,
    error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConversationCreateResponse {
    ok: bool,
    error: Option<String>,
    channel: Option<SlackChannel>,
}

#[derive(Debug, Deserialize)]
struct SlackChannel {
    id: String,
}

#[derive(Debug, Deserialize)]
struct ChatPostMessageResponse {
    ok: bool,
    error: Option<String>,
    ts: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConversationHistoryResponse {
    ok: bool,
    error: Option<String>,
    messages: Option<Vec<SlackMessage>>,
}

#[derive(Debug, Deserialize)]
struct SlackMessage {
    text: Option<String>,
}

// Maps topic names to Slack channel IDs, and tracks offsets per topic-partition
#[derive(Clone, Debug, Default)]
struct TopicState {
    channel_id: String,
    topic: CreatableTopic,
    // ts values in order, per partition (we only use partition 0 for Slack)
    messages: Vec<String>,
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Group {
    detail: GroupDetail,
    version: Option<Version>,
}

#[derive(Clone, Debug)]
pub struct Engine {
    cluster: String,
    node: i32,
    advertised_listener: Url,
    token: String,
    client: Client,

    // topic name -> TopicState
    topics: Arc<Mutex<BTreeMap<String, TopicState>>>,
    // consumer group offsets: (group_id, topition) -> offset
    committed_offsets: Arc<Mutex<BTreeMap<(String, Topition), i64>>>,
    groups: Arc<Mutex<BTreeMap<String, Group>>>,
}

impl Engine {
    pub fn new(cluster: String, node: i32, advertised_listener: Url, token: String) -> Self {
        Self {
            cluster,
            node,
            advertised_listener,
            token,
            client: Client::new(),
            topics: Arc::new(Mutex::new(BTreeMap::new())),
            committed_offsets: Arc::new(Mutex::new(BTreeMap::new())),
            groups: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Sanitize a Kafka topic name into a valid Slack channel name.
    /// Slack channels: lowercase, no spaces, max 80 chars, only letters/numbers/hyphens/underscores.
    fn to_channel_name(topic: &str) -> String {
        topic
            .to_lowercase()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
            .take(80)
            .collect()
    }

    async fn slack_post<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        form: &[(&str, &str)],
    ) -> Result<T> {
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .form(form)
            .send()
            .await
            .map_err(|e| Error::Message(format!("Slack API error: {e}")))?;

        let body = response
            .text()
            .await
            .map_err(|e| Error::Message(format!("Slack API read error: {e}")))?;

        serde_json::from_str(&body).map_err(|e| {
            Error::Message(format!("Slack API parse error: {e}, body: {body}"))
        })
    }

    /// Search for an existing Slack channel by name.
    /// Uses conversations.list (requires channels:read scope).
    async fn find_channel_by_name(&self, name: &str) -> Result<Option<String>> {
        // Paginate through channels looking for an exact name match.
        let mut cursor = String::new();
        loop {
            let mut params = vec![("types", "public_channel"), ("limit", "200")];
            if !cursor.is_empty() {
                params.push(("cursor", &cursor));
            }

            let resp: serde_json::Value = self
                .slack_get("https://slack.com/api/conversations.list", &params)
                .await?;

            let ok = resp.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
            if !ok {
                return Ok(None);
            }

            if let Some(channels) = resp.get("channels").and_then(|v| v.as_array()) {
                for ch in channels {
                    if ch.get("name").and_then(|v| v.as_str()) == Some(name) {
                        return Ok(ch.get("id").and_then(|v| v.as_str()).map(String::from));
                    }
                }
            }

            // Check for next page
            let next = resp
                .get("response_metadata")
                .and_then(|m| m.get("next_cursor"))
                .and_then(|c| c.as_str())
                .unwrap_or("");

            if next.is_empty() {
                break;
            }
            cursor = next.to_string();
        }
        Ok(None)
    }

    async fn slack_get<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        params: &[(&str, &str)],
    ) -> Result<T> {
        let response = self
            .client
            .get(url)
            .bearer_auth(&self.token)
            .query(params)
            .send()
            .await
            .map_err(|e| Error::Message(format!("Slack API error: {e}")))?;

        let body = response
            .text()
            .await
            .map_err(|e| Error::Message(format!("Slack API read error: {e}")))?;

        serde_json::from_str(&body).map_err(|e| {
            Error::Message(format!("Slack API parse error: {e}, body: {body}"))
        })
    }
}

use base64::{Engine as Base64Engine, engine::general_purpose::STANDARD as BASE64};

#[async_trait]
impl Storage for Engine {
    #[instrument(skip_all)]
    async fn register_broker(&self, _broker_registration: BrokerRegistrationRequest) -> Result<()> {
        Ok(())
    }

    #[instrument(skip_all)]
    async fn brokers(&self) -> Result<Vec<DescribeClusterBroker>> {
        let broker_id = self.node;
        let host = self
            .advertised_listener
            .host_str()
            .unwrap_or("0.0.0.0")
            .into();
        let port = self.advertised_listener.port().unwrap_or(9092).into();

        Ok(vec![
            DescribeClusterBroker::default()
                .broker_id(broker_id)
                .host(host)
                .port(port)
                .rack(None),
        ])
    }

    #[instrument(skip_all)]
    async fn create_topic(&self, topic: CreatableTopic, _validate_only: bool) -> Result<Uuid> {
        let channel_name = Self::to_channel_name(&topic.name);

        // Check local state first
        {
            let topics = self.topics.lock().map_err(|_| Error::Poison)?;
            if topics.contains_key(&topic.name) {
                return Err(Error::Api(ErrorCode::TopicAlreadyExists));
            }
        }

        // First, try to find an existing channel with a matching name.
        // This allows pre-created channels to be used without channels:manage scope.
        let channel_id = if let Some(id) = self.find_channel_by_name(&channel_name).await? {
            debug!(%channel_name, %id, "found existing Slack channel for topic");
            id
        } else {
            // Fall back to creating the channel (requires channels:manage scope)
            let resp: ConversationCreateResponse = self
                .slack_post(
                    "https://slack.com/api/conversations.create",
                    &[("name", &channel_name)],
                )
                .await?;

            if resp.ok {
                resp.channel
                    .map(|c| c.id)
                    .ok_or_else(|| Error::Message("No channel in response".into()))?
            } else {
                let err = resp.error.unwrap_or_default();
                if err == "name_taken" {
                    return Err(Error::Api(ErrorCode::TopicAlreadyExists));
                }
                return Err(Error::Message(format!(
                    "Slack channel #{channel_name} does not exist and cannot be created \
                     (conversations.create failed: {err}). \
                     Pre-create the channel or grant the channels:manage scope."
                )));
            }
        };

        let state = TopicState {
            channel_id,
            topic: topic.clone(),
            messages: Vec::new(),
        };

        _ = self
            .topics
            .lock()
            .map_err(|_| Error::Poison)?
            .insert(topic.name.clone(), state);

        Ok(Uuid::now_v7())
    }

    #[instrument(skip_all)]
    async fn delete_records(
        &self,
        _topics: &[DeleteRecordsTopic],
    ) -> Result<Vec<DeleteRecordsTopicResult>> {
        Err(Error::FeatureNotEnabled {
            feature: "slack".into(),
            message: "cannot delete Slack messages".into(),
        })
    }

    #[instrument(skip_all)]
    async fn delete_topic(&self, topic: &TopicId) -> Result<ErrorCode> {
        // Only remove from local state — don't archive the Slack channel so
        // we don't need channels:manage scope. The channel stays around for
        // history and can be re-attached later.
        if let TopicId::Name(name) = topic {
            _ = self
                .topics
                .lock()
                .map_err(|_| Error::Poison)?
                .remove(name.as_str());
        }

        Ok(ErrorCode::None)
    }

    #[instrument(skip_all)]
    async fn incremental_alter_resource(
        &self,
        resource: AlterConfigsResource,
    ) -> Result<AlterConfigsResourceResponse> {
        Ok(AlterConfigsResourceResponse::default()
            .error_code(ErrorCode::None.into())
            .error_message(Some(ErrorCode::None.to_string()))
            .resource_name(resource.resource_name)
            .resource_type(resource.resource_type))
    }

    #[instrument(skip_all)]
    async fn produce(
        &self,
        _transaction_id: Option<&str>,
        topition: &Topition,
        deflated: Batch,
    ) -> Result<i64> {
        let channel_id = {
            let topics = self.topics.lock().map_err(|_| Error::Poison)?;
            topics
                .get(topition.topic())
                .map(|s| s.channel_id.clone())
                .ok_or_else(|| Error::Api(ErrorCode::UnknownTopicOrPartition))?
        };

        // Serialize the batch to bytes and base64-encode for Slack
        let batch_bytes: Bytes = deflated.into();
        let encoded = BASE64.encode(&batch_bytes);

        // Post with a prefix so we can identify Kafka messages vs. regular chat
        let text = format!("kafka:batch:{encoded}");

        let resp: ChatPostMessageResponse = self
            .slack_post(
                "https://slack.com/api/chat.postMessage",
                &[("channel", &channel_id), ("text", &text)],
            )
            .await?;

        if !resp.ok {
            return Err(Error::Message(format!(
                "Slack chat.postMessage failed: {}",
                resp.error.unwrap_or_default()
            )));
        }

        let ts = resp
            .ts
            .ok_or_else(|| Error::Message("No ts in Slack response".into()))?;

        // Track the message timestamp as our offset mapping
        let offset = {
            let mut topics = self.topics.lock().map_err(|_| Error::Poison)?;
            let state = topics
                .get_mut(topition.topic())
                .ok_or_else(|| Error::Api(ErrorCode::UnknownTopicOrPartition))?;
            state.messages.push(ts);
            (state.messages.len() - 1) as i64
        };

        debug!(%offset, topic = topition.topic(), "produced message to Slack");

        Ok(offset)
    }

    #[instrument(skip_all)]
    async fn fetch(
        &self,
        topition: &Topition,
        offset: i64,
        _min_bytes: u32,
        _max_bytes: u32,
        _isolation_level: IsolationLevel,
    ) -> Result<Vec<Batch>> {
        let (channel_id, ts_values) = {
            let topics = self.topics.lock().map_err(|_| Error::Poison)?;
            let state = topics
                .get(topition.topic())
                .ok_or_else(|| Error::Api(ErrorCode::UnknownTopicOrPartition))?;

            let start = offset as usize;
            if start >= state.messages.len() {
                return Ok(vec![]);
            }

            let ts_slice = state.messages[start..].to_vec();
            (state.channel_id.clone(), ts_slice)
        };

        let mut batches = Vec::new();

        for ts in &ts_values {
            // Fetch this specific message from Slack using conversations.history
            // with oldest=ts and latest=ts (inclusive requires a tiny epsilon)
            let oldest = ts.clone();
            let latest_f: f64 = ts
                .parse::<f64>()
                .map_err(|_| Error::Message("invalid Slack ts".into()))?
                + 0.000001;
            let latest = format!("{latest_f:.6}");

            let resp: ConversationHistoryResponse = self
                .slack_get(
                    "https://slack.com/api/conversations.history",
                    &[
                        ("channel", &channel_id),
                        ("oldest", &oldest),
                        ("latest", &latest),
                        ("inclusive", "true"),
                        ("limit", "1"),
                    ],
                )
                .await?;

            if !resp.ok {
                debug!(error = ?resp.error, "failed to fetch from Slack");
                continue;
            }

            if let Some(messages) = resp.messages {
                for msg in messages {
                    if let Some(text) = &msg.text
                        && let Some(encoded) = text.strip_prefix("kafka:batch:")
                        && let Ok(data) = BASE64.decode(encoded)
                        && let Ok(batch) = Batch::try_from(Bytes::from(data))
                    {
                        batches.push(batch);
                    }
                }
            }
        }

        Ok(batches)
    }

    #[instrument(skip_all)]
    async fn offset_stage(&self, topition: &Topition) -> Result<OffsetStage> {
        let topics = self.topics.lock().map_err(|_| Error::Poison)?;
        let last_offset = topics
            .get(topition.topic())
            .map(|s| s.messages.len() as i64)
            .unwrap_or(0);
        Ok(OffsetStage {
            last_stable: last_offset,
            high_watermark: last_offset,
            log_start: 0,
        })
    }

    #[instrument(skip_all)]
    async fn offset_commit(
        &self,
        group: &str,
        _retention: Option<Duration>,
        offsets: &[(Topition, OffsetCommitRequest)],
    ) -> Result<Vec<(Topition, ErrorCode)>> {
        let mut committed = self.committed_offsets.lock().map_err(|_| Error::Poison)?;
        Ok(offsets
            .iter()
            .map(|(topition, req)| {
                // Extract offset via serde since the field is private
                if let Ok(json) = serde_json::to_value(req)
                    && let Some(offset) = json.get("offset").and_then(|v| v.as_i64())
                {
                    _ = committed.insert(
                        (group.to_string(), topition.to_owned()),
                        offset,
                    );
                }
                (topition.to_owned(), ErrorCode::None)
            })
            .collect())
    }

    #[instrument(skip_all)]
    async fn committed_offset_topitions(&self, group_id: &str) -> Result<BTreeMap<Topition, i64>> {
        let committed = self.committed_offsets.lock().map_err(|_| Error::Poison)?;
        Ok(committed
            .iter()
            .filter(|((g, _), _)| g == group_id)
            .map(|((_, tp), offset)| (tp.to_owned(), *offset))
            .collect())
    }

    #[instrument(skip_all)]
    async fn offset_fetch(
        &self,
        group_id: Option<&str>,
        topics: &[Topition],
        _require_stable: Option<bool>,
    ) -> Result<BTreeMap<Topition, i64>> {
        let committed = self.committed_offsets.lock().map_err(|_| Error::Poison)?;
        Ok(topics
            .iter()
            .map(|topition| {
                let offset = group_id
                    .and_then(|g| committed.get(&(g.to_string(), topition.to_owned())))
                    .copied()
                    .unwrap_or(0);
                (topition.to_owned(), offset)
            })
            .collect())
    }

    #[instrument(skip_all)]
    async fn list_offsets(
        &self,
        _isolation_level: IsolationLevel,
        offsets: &[(Topition, ListOffset)],
    ) -> Result<Vec<(Topition, ListOffsetResponse)>> {
        let topics = self.topics.lock().map_err(|_| Error::Poison)?;
        Ok(offsets
            .iter()
            .map(|(topition, list_offset)| {
                let msg_count = topics
                    .get(topition.topic())
                    .map(|s| s.messages.len() as i64)
                    .unwrap_or(0);

                let offset = match list_offset {
                    ListOffset::Earliest => Some(0),
                    ListOffset::Latest => Some(msg_count),
                    ListOffset::Timestamp(_) => Some(msg_count),
                };

                (
                    topition.to_owned(),
                    ListOffsetResponse {
                        error_code: ErrorCode::None,
                        timestamp: None,
                        offset,
                    },
                )
            })
            .collect())
    }

    #[instrument(skip_all)]
    async fn metadata(&self, _topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
        let node_id = self.node;
        let host = self
            .advertised_listener
            .host_str()
            .unwrap_or("0.0.0.0")
            .into();
        let port = self.advertised_listener.port().unwrap_or(9092).into();

        let topics_state = self.topics.lock().map_err(|_| Error::Poison)?;
        let topics: Vec<MetadataResponseTopic> = topics_state
            .values()
            .map(|state| {
                MetadataResponseTopic::default()
                    .error_code(ErrorCode::None.into())
                    .is_internal(Some(false))
                    .name(Some(state.topic.name.clone()))
                    .partitions(Some(
                        (0..state.topic.num_partitions.max(1))
                            .map(|partition_index| {
                                MetadataResponsePartition::default()
                                    .leader_id(self.node)
                                    .leader_epoch(Some(-1))
                                    .partition_index(partition_index)
                                    .error_code(ErrorCode::None.into())
                                    .offline_replicas(Some([].into()))
                                    .replica_nodes(Some(vec![self.node]))
                                    .isr_nodes(Some(vec![self.node]))
                            })
                            .collect(),
                    ))
                    .topic_id(Some(NULL_TOPIC_ID))
                    .topic_authorized_operations(Some(i32::MIN))
            })
            .collect();

        Ok(MetadataResponse {
            cluster: Some(self.cluster.clone()),
            controller: Some(self.node),
            brokers: [MetadataResponseBroker::default()
                .node_id(node_id)
                .host(host)
                .port(port)
                .rack(None)]
            .into(),
            topics,
        })
    }

    #[instrument(skip_all)]
    async fn describe_config(
        &self,
        name: &str,
        resource: ConfigResource,
        _keys: Option<&[String]>,
    ) -> Result<DescribeConfigsResult> {
        Ok(DescribeConfigsResult::default()
            .configs(Some([].into()))
            .resource_name(name.to_string())
            .resource_type(resource.into())
            .error_code(ErrorCode::None.into())
            .error_message(Some(ErrorCode::None.to_string())))
    }

    #[instrument(skip_all)]
    async fn describe_topic_partitions(
        &self,
        _topics: Option<&[TopicId]>,
        _partition_limit: i32,
        _cursor: Option<Topition>,
    ) -> Result<Vec<DescribeTopicPartitionsResponseTopic>> {
        let topics = self.topics.lock().map_err(|_| Error::Poison)?;
        Ok(topics
            .values()
            .map(|state| {
                DescribeTopicPartitionsResponseTopic::default()
                    .error_code(ErrorCode::None.into())
                    .name(Some(state.topic.name.clone()))
                    .partitions(Some(
                        (0..state.topic.num_partitions.max(1))
                            .map(|partition_index| {
                                DescribeTopicPartitionsResponsePartition::default()
                                    .leader_id(self.node)
                                    .partition_index(partition_index)
                                    .isr_nodes(Some(vec![self.node]))
                            })
                            .collect(),
                    ))
            })
            .collect())
    }

    #[instrument(skip_all)]
    async fn list_groups(&self, _states_filter: Option<&[String]>) -> Result<Vec<ListedGroup>> {
        Ok([].into())
    }

    #[instrument(skip_all)]
    async fn delete_groups(
        &self,
        group_ids: Option<&[String]>,
    ) -> Result<Vec<DeletableGroupResult>> {
        Ok(group_ids
            .unwrap_or_default()
            .iter()
            .map(|group_id| {
                DeletableGroupResult::default()
                    .error_code(ErrorCode::None.into())
                    .group_id(group_id.to_owned())
            })
            .collect())
    }

    #[instrument(skip_all)]
    async fn describe_groups(
        &self,
        group_ids: Option<&[String]>,
        _include_authorized_operations: bool,
    ) -> Result<Vec<NamedGroupDetail>> {
        Ok(group_ids
            .unwrap_or_default()
            .iter()
            .map(|name| NamedGroupDetail {
                name: name.to_owned(),
                response: GroupDetailResponse::ErrorCode(ErrorCode::GroupIdNotFound),
            })
            .collect())
    }

    #[instrument(skip_all)]
    async fn update_group(
        &self,
        group_id: &str,
        detail: GroupDetail,
        version: Option<Version>,
    ) -> Result<Version, UpdateError<GroupDetail>> {
        self.groups
            .lock()
            .map_err(|err| UpdateError::Error(err.into()))
            .and_then(|mut groups| {
                let group = groups.entry(group_id.to_string()).or_insert(Group {
                    detail: detail.clone(),
                    version: version.clone(),
                });

                if group.version == version {
                    let id = Uuid::now_v7();
                    let version = Version {
                        e_tag: Some(id.to_string()),
                        version: Some(id.to_string()),
                    };

                    group.detail = detail;
                    group.version = Some(version.clone());

                    Ok(version)
                } else {
                    Err(UpdateError::Outdated {
                        current: Box::new(group.detail.clone()),
                        version: group.version.clone().unwrap_or_default(),
                    })
                }
            })
    }

    #[instrument(skip_all)]
    async fn init_producer(
        &self,
        _transaction_id: Option<&str>,
        _transaction_timeout_ms: i32,
        _producer_id: Option<i64>,
        _producer_epoch: Option<i16>,
    ) -> Result<ProducerIdResponse> {
        Ok(ProducerIdResponse {
            error: ErrorCode::None,
            id: 6,
            epoch: 6,
        })
    }

    #[instrument(skip_all)]
    async fn txn_add_offsets(
        &self,
        _transaction_id: &str,
        _producer_id: i64,
        _producer_epoch: i16,
        _group_id: &str,
    ) -> Result<ErrorCode> {
        Ok(ErrorCode::None)
    }

    #[instrument(skip_all)]
    async fn txn_add_partitions(
        &self,
        partitions: TxnAddPartitionsRequest,
    ) -> Result<TxnAddPartitionsResponse> {
        Ok(match partitions {
            TxnAddPartitionsRequest::VersionZeroToThree { topics, .. } => {
                TxnAddPartitionsResponse::VersionZeroToThree(
                    topics
                        .iter()
                        .map(|topic| {
                            AddPartitionsToTxnTopicResult::default()
                                .name(topic.name.clone())
                                .results_by_partition(Some([].into()))
                        })
                        .collect(),
                )
            }
            TxnAddPartitionsRequest::VersionFourPlus { transactions } => {
                TxnAddPartitionsResponse::VersionFourPlus(
                    transactions
                        .iter()
                        .map(|_| AddPartitionsToTxnResult::default())
                        .collect(),
                )
            }
        })
    }

    #[instrument(skip_all)]
    async fn txn_offset_commit(
        &self,
        offsets: TxnOffsetCommitRequest,
    ) -> Result<Vec<TxnOffsetCommitResponseTopic>> {
        Ok(offsets
            .topics
            .iter()
            .map(|topic| TxnOffsetCommitResponseTopic::default().name(topic.name.clone()))
            .collect())
    }

    #[instrument(skip_all)]
    async fn txn_end(
        &self,
        _transaction_id: &str,
        _producer_id: i64,
        _producer_epoch: i16,
        _committed: bool,
    ) -> Result<ErrorCode> {
        Ok(ErrorCode::None)
    }

    #[instrument(skip_all)]
    async fn maintain(&self, _now: SystemTime) -> Result<()> {
        Ok(())
    }

    #[instrument(skip_all)]
    async fn cluster_id(&self) -> Result<String> {
        Ok(self.cluster.clone())
    }

    #[instrument(skip_all)]
    async fn node(&self) -> Result<i32> {
        Ok(self.node)
    }

    #[instrument(skip_all)]
    async fn advertised_listener(&self) -> Result<Url> {
        Ok(self.advertised_listener.clone())
    }

    #[instrument(skip_all)]
    async fn ping(&self) -> Result<()> {
        // Test Slack API connectivity with auth.test
        let resp: SlackResponse = self
            .slack_post("https://slack.com/api/auth.test", &[])
            .await?;

        if resp.ok {
            Ok(())
        } else {
            Err(Error::Message(format!(
                "Slack auth.test failed: {}",
                resp.error.unwrap_or_default()
            )))
        }
    }

    #[instrument(skip_all)]
    async fn delete_user_scram_credential(
        &self,
        _user: &str,
        _mechanism: ScramMechanism,
    ) -> Result<()> {
        Err(Error::FeatureNotEnabled {
            feature: "slack".into(),
            message: "SCRAM not supported with Slack backend".into(),
        })
    }

    #[instrument(ret)]
    async fn upsert_user_scram_credential(
        &self,
        _user: &str,
        _mechanism: ScramMechanism,
        _credential: ScramCredential,
    ) -> Result<()> {
        Err(Error::FeatureNotEnabled {
            feature: "slack".into(),
            message: "SCRAM not supported with Slack backend".into(),
        })
    }

    #[instrument(ret)]
    async fn user_scram_credential(
        &self,
        _user: &str,
        _mechanism: ScramMechanism,
    ) -> Result<Option<ScramCredential>> {
        Err(Error::FeatureNotEnabled {
            feature: "slack".into(),
            message: "SCRAM not supported with Slack backend".into(),
        })
    }
}

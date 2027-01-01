use std::time::Duration;
use bytes::Bytes;
use futures_util::stream;
use reqwest::{Body, Client};
use std::time::Duration;
use futures::stream::join_all;

use crate::data::shard;
use crate::data::store::{ShardStore};
use crate::data::disk::{ShardDisk};
use crate::net::payloads;


pub enum ClientError {
    NotInitialized,
    InvalidFilePath,
    FileNotFound,
}

pub struct Client {
    ts_node: &tailscale.Node
    config: &config.Config,
    shard_store: &store.ShardStore,
    shard_disk: &disk.ShardDisk,
    // TODO Move port to Config

    /// GET /status
    async pub fn get_statuses(&self) -> tools::StatusPayload {
        let fetch_statuses = self.ts_node.find_peers()
            .map(|_, ip| async move {
                let (h2_client, h2_conn) = connect_h2_node(ip, self.config.port);

                let req = Request::builder()
                    .method(Method::GET)
                    .uri(format!("/status"));

                let (resp_future, _) = h2_client.send_request(req);

                Ok(resp_future.await?);
            });

        join_all(fetch_statuses).await;
    }
    
    /// Shards a file and PUTS a shard on designated nodes
    /// on the network
    pub fn upload_file(&self, file_path: impl AsRef<Path>) {
        let peers = self.ts_node.find_peers.values()();

        let peers_info = peers
            .map(|peer_ip| {
                let status = self.get_status(peer_ip); // TODO
                ShardSplit::NodeInfo{
                    .Remote(peer_ip),
                    self.config.capacity_bytes - self.shard_store.used_bytes(),
                    self.config.availability
                }
            });
        
        // TODO Check for worst case where local node is storing more
        // data than the original file when it has to stage for an
        // offline node

        let distribution = Shard::distribute_shards(
            peers_info,
            self.config.FaultTolerance,
            std::fs::metadata::(file_path)?.len();
        );

        let sharded_file = Shard::from_file(
            file_path,
            distribution.shard_counts,
            distribution.shard_size
        );

        let mut payloads = Vec::new();
        let mut data_idx: usize = 0;
        let mut parity_idx: usize = sharded_file.metadata().shard_counts.data;

        for a in distribution.remote_allocations {
             let h2_client = match a.target_node {
                Shard::Remote(peer_uri) => {
                    let (h2_client, _) = connect_h2_node();
                    h2_client
                },
                Shard::Local => {
                    for 0..a.shard_counts.data {
                        let uri = self.shard_disk.write_shard(
                            sharded_file.metadata().file_hash,
                            data_idx,
                            sharded_file.shard(data_idx)
                        )?;
                        self.shard_store.store_local_shard(
                           LocalShard{
                               sharded_file.metadata().file_hash,
                               data_idx,
                               uri,
                               true,
                               None,
                               sharded_file.metadata().shard_size
                           }
                        );
                        data_idx += 1;
                    }

                    for 0..a.shard_counts.parity {
                        let uri = self.shard_disk.write_shard(
                            sharded_file.metadata().file_hash,
                            parity_idx,
                            sharded_file.shard(data_idx + parity_idx)
                        )?;
                        self.shard_store.store_local_shard(
                           LocalShard{
                               sharded_file.metadata().file_hash,
                               data_idx + parity_idx,
                               uri,
                               true,
                               None,
                               sharded_file.metadata().shard_size
                           }
                        );
                        parity_idx += 1;
                    }
                }
            };

            for 0..a.shard_counts.data {
                payloads.push((
                    h2_client.clone(),
                    payloads::Shard{
                        sharded_file.metadata().hash,
                        data_idx,
                        sharded_file.shard_bytes(data_idx),
                        &peer_uri
                    }
                ));
                data_idx += 1;
            }

            for 0..a.shard_counts.parity {
                payloads.push((
                    h2_client.clone(),
                    payloads::Shard{
                        sharded_file.metadata().hash,
                        parity_idx,
                        sharded_file.shard_bytes(parity_idx);
                        &peer_uri
                    }
                ));
                parity_idx += 1;
            }
        }

        let uploads = payloads
            .iter()
            .map(|h2_client, payload| async move {
                match upload_to_peer(h2_client, &payload).await {
                    Ok(resp) => Ok(resp),
                    Err(err) => {
                        let uri = self.shard_disk.write_shard(
                            payload.file_hash,
                            payload.idx,
                            payload.data
                        )?;
                        self.shard_store.store_local_shard(
                           LocalShard{
                               payload.file_hash,
                               payload.idx,
                               uri,
                               true,
                               payload.remote_uri,
                               sharded_file.shard_size
                           }
                        );
                    }
                }
            });

        let results = join_all(uploads).await;
    }

    /// GET /shard
    /// Rebuilds a file locally by GET-ing shards off the network
    pub fn download_file() {
    }

    /// DELETE /shard
    /// DELETEs all shards off the network pertainent to the file
    /// Includes local shard
    pub fn delete_file() {
    }
}

/// PUT /shard
async fn upload_to_peer(
    mut h2_client: SendRequest<Bytes>,
    payload: tools::payloads::Shard
) -> Result<,> {
    h2_client.ready().await?;

    let header = payload.encode_header();
    let content_length = header.len() + payload.data.len();

    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!("/shard"))
        .header("content-length", content_length)
        .body(())?;

    let (resp_future, mut send_stream) = h2_client.send_request(req);

    // TODO Need to stream the remote_uri too

    let header_bytes = Bytes::copy_from_slice(&header);
    send_stream.send_data(header_bytes, false)?;

    let mut offset = 0;
    let len = payload.data.len();
    while (offset < len) {
        let end = (offset + STREAM_CHUNKS_SIZE).min(len);
        let is_last = chunk.peek().is_none();

        let chunk = payload.data.slice(offset..end);

        send_stream.resevere_capacity(chunk.len());
        std::future::poll_fn(|cs| send_strea.poll_capacity(cs)).await;
        send_stream.send_data(chunk, is_last)?;

        offset = end;
    }

    Ok(resp_future.await?);
}

fn connect_h2_node() -> (&, &) {
    let peer_conn = self.ts_node
        .transport()
        .dial(peer_uri, self.config.port);

    let (h2_client, h2_conn) = h2::client::handshake(conn).await?;
    tokio::spawn(async move { if let _  = h2_conn.await { eprintln!{"connection error"} } });

    (h2_client, h2_conn)
}

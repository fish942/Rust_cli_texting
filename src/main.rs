
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader, AsyncWriteExt};
use tokio::sync::broadcast;

#[derive(Serialize, Deserialize, Clone, Debug)]
struct ChatMessage {
    name: String,
    text: String
}
#[tokio::main]
async fn main() {
    // listen to port 8080
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await.expect("Failed to bind");
    println!("server is up");

    let (tx,  _rx) = broadcast::channel(16);

    loop {
        match listener.accept().await {
            Ok((mut stream, addr)) => {
                println!("new connection: {}", addr);
                // tx = sender, rx = receiver
                let client_tx = tx.clone();
                let mut client_rx = tx.subscribe();

                tokio::spawn(async move  {
                    let (reader, mut writer) = stream.split();
                    let mut lines = BufReader::new(reader).lines();

                    loop {
                        tokio::select! {
                            result = lines.next_line() => {
                                let maybe_line = result.expect("connection failed");
                                match maybe_line {
                                    None => {println!("client disconnected at: {}", addr); break }
                                    Some(line)  => {
                                        match serde_json::from_str::<ChatMessage>(&line) {
                                            Ok(msg) => {
                                                println!("{}: {}", msg.name, msg.text);
                                                client_tx.send((addr, msg)).expect("error cannot send message"); // send into channel, to everyone
                                            }
                                            Err(e) => println!("error not json: {}", e)
                                        }

                                    }
                                }
                            }
                            result = client_rx.recv() => {
                                if let Ok((from, msg)) = result {
                                    if from != addr {
                                        let mut json = serde_json::to_string(&msg).expect("error, cannot parse to json");
                                         json.push('\n');
                                        writer.write_all(json.as_bytes()).await.expect("error :3");
                                    }

                                }
                            }
                        }
                    }
                });
            }
            Err(e) => println!("connection failed: {}", e)
        }

    }


}

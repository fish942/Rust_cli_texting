use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Serialize, Deserialize, Clone, Debug)]
struct ChatMessage {
    name: String,
    text: String
}
#[tokio::main]
async fn main() {
    let name = std::env::args().nth(1).expect("tip: cargo run --bin client -- name");
    let mut stream = tokio::net::TcpStream::connect("127.0.0.1:8080").await.expect("cannot connect with server");

    let (reader, mut writer) = stream.split();
    let mut keyboard = BufReader::new(tokio::io::stdin()).lines(); // User input
    let mut server = BufReader::new(reader).lines();

    loop {
        tokio::select! {
            result = keyboard.next_line() => {
                match result.unwrap() {
                    None => { println!("Goodbye!"); break }
                    Some(line) => {
                        let msg = ChatMessage {name: name.clone(), text: line };
                        let mut json = serde_json::to_string(&msg).expect("error, cannot parse to json");
                        json.push('\n');
                        writer.write_all(json.as_bytes()).await.expect("error :3");
                    }
                }
            }
            result = server.next_line() => {
                match result.unwrap() {
                    None => {println!("server disconnected"); break }
                    Some(line)  => {
                        match serde_json::from_str::<ChatMessage>(&line) {
                            Ok(msg) => println!("{}: {}", msg.name, msg.text),
                            Err(e) => println!("error not json: {}", e)
                        }
                    }
                }
            }
        }

    }
}

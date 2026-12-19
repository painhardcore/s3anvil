use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let connections: usize = args[2].parse().unwrap();
    if args[1] == "receive" {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        println!("{}", server.local_addr().unwrap());
        let readers: Vec<_> = (0..connections)
            .map(|_| {
                let (mut client, _) = server.accept().unwrap();
                thread::spawn(move || {
                    let mut buffer = vec![0; 1024 * 1024];
                    let mut received = 0u64;
                    loop {
                        let n = client.read(&mut buffer).unwrap();
                        if n == 0 {
                            return received;
                        }
                        received += n as u64;
                    }
                })
            })
            .collect();
        let bytes: u64 = readers.into_iter().map(|t| t.join().unwrap()).sum();
        println!("{bytes}");
    } else {
        let clients: Vec<_> = (0..connections)
            .map(|_| TcpStream::connect(&args[3]).unwrap())
            .collect();
        let start = Instant::now();
        let stop = start + Duration::from_secs(3);
        let writers: Vec<_> = clients
            .into_iter()
            .map(|mut client| {
                thread::spawn(move || {
                    let buffer = vec![85; 1024 * 1024];
                    let mut sent = 0u64;
                    while Instant::now() < stop {
                        client.write_all(&buffer).unwrap();
                        sent += buffer.len() as u64;
                    }
                    sent
                })
            })
            .collect();
        let sent: u64 = writers.into_iter().map(|t| t.join().unwrap()).sum();
        println!("{sent} {}", start.elapsed().as_secs_f64());
    }
}

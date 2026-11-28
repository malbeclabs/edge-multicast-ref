//! Linux transport interop. Run via tests/transport/ci.sh.
#![cfg(target_os = "linux")]

use multicast_fec::{Code, Decoder, Encoder, Error, Insert};
use std::io::Write;
use std::process::{Command, Stdio};

const WIDTH: usize = 64;

fn cell(block: u8, row: u8) -> [u8; WIDTH] {
    std::array::from_fn(|i| block.wrapping_mul(41) ^ row.wrapping_mul(73) ^ i as u8)
}

// The first three octets are test-only framing: block, row index, closed extent.
fn packet(block: u8, row: u8, n: u8, bytes: &[u8]) -> Vec<u8> {
    let mut packet = vec![block, row, n];
    packet.extend_from_slice(bytes);
    packet
}

fn send_rows(code: &Code) -> Vec<Vec<u8>> {
    let mut packets = Vec::new();
    for (block, n, with_repair) in [(0, 8, true), (1, 5, true), (2, 8, false)] {
        let mut encoder = Encoder::new(code.clone()).unwrap();
        let mut rows = Vec::new();
        for i in 0..n {
            let input_cell = cell(block, i);
            let index = encoder.push(&input_cell).unwrap();
            rows.push(packet(block, index, n, &input_cell));
        }
        encoder.finish(|index, bytes| rows.push(packet(block, index, n, bytes)));
        // Present repair rows first. Omit input rows 2 and 5 and repeat row 0.
        for row in rows.into_iter().rev() {
            let i = row[1];
            if matches!(i, 2 | 5) || (!with_repair && i >= 8) {
                continue;
            }
            if i == 0 {
                packets.push(row.clone());
            }
            packets.push(row);
        }
    }
    packets
}

fn exchange(packets: &[Vec<u8>], tx: &str, rx: &str) -> Vec<Vec<u8>> {
    let mut child = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/transport/network.py"
        ))
        .args([tx, rx])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for packet in packets {
        input
            .write_all(&(packet.len() as u16).to_be_bytes())
            .unwrap();
        input.write_all(packet).unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{tx} -> {rx}: {}", output.status);
    let mut data = output.stdout.as_slice();
    let mut received = Vec::new();
    while !data.is_empty() {
        let size = usize::from(u16::from_be_bytes(data[..2].try_into().unwrap()));
        let (row, tail) = data[2..].split_at(size);
        received.push(row.to_vec());
        data = tail;
    }
    received
}

#[test]
#[ignore = "requires Linux network namespaces, BPF and AF_XDP copy mode"]
fn kernel_and_xsk() {
    let code = Code::new(8, 2, WIDTH).unwrap();
    let packets = send_rows(&code);
    for tx in ["udp", "xsk"] {
        for rx in ["udp", "xsk"] {
            let observed = exchange(&packets, tx, rx);
            assert_eq!(observed, packets, "{tx} -> {rx}: received rows");
            for (block, n, missing) in [(0, 8, vec![2, 5]), (1, 5, vec![2]), (2, 8, vec![])] {
                let mut decoder = Decoder::new(code.clone()).unwrap();
                let mut scratch = vec![0; code.scratch_bytes()];
                let mut duplicates = 0;
                for p in observed.iter().filter(|p| p[0] == block) {
                    assert_eq!(p[2], n);
                    let result = decoder.insert(p[1], &p[3..], Some(n)).unwrap();
                    duplicates += usize::from(result == Insert::Duplicate);
                }
                assert_eq!(duplicates, 1);
                let mut recovered = vec![];
                let result = decoder.recover_into(&mut scratch, |index, bytes| {
                    assert_eq!(bytes, cell(block, index));
                    recovered.push(index);
                });
                if block == 2 {
                    assert_eq!(result, Err(Error::InsufficientRank));
                } else {
                    assert_eq!(result, Ok(missing.len() as u8));
                }
                assert_eq!(recovered, missing);
            }
            eprintln!("multicast {tx} -> {rx}: full, shortened and repair-withheld blocks passed");
        }
    }
}

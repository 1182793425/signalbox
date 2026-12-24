use std::net::SocketAddr;
use tokio::net::UdpSocket;

const MAGIC_COOKIE: u32 = 0x2112_A442;

/// Minimal RFC 5389 STUN Binding responder (UDP IPv4).
/// Runs alongside the HTTP/WS signaling server (UDP port is independent of TCP port).
pub async fn run_stun_server(bind_addr: String) {
    let socket = match UdpSocket::bind(&bind_addr).await {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!("STUN responder failed to bind udp://{bind_addr}: {e}");
            return;
        }
    };
    tracing::info!("signalbox STUN responder listening on udp://{bind_addr}");

    let mut buf = [0u8; 512];
    loop {
        let Ok((n, from)) = socket.recv_from(&mut buf).await else {
            continue;
        };
        if n < 20 {
            continue;
        }
        // Binding Request (0x0001) + RFC 5389 magic cookie
        if buf[0] != 0x00 || buf[1] != 0x01 {
            continue;
        }
        if u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]) != MAGIC_COOKIE {
            continue;
        }
        let SocketAddr::V4(v4) = from else {
            continue;
        };
        let octets = v4.ip().octets();
        let magic = MAGIC_COOKIE.to_be_bytes();
        let xor_port = v4.port() ^ ((MAGIC_COOKIE >> 16) as u16);

        let mut resp = [0u8; 32];
        resp[0] = 0x01;
        resp[1] = 0x01; // Binding Success Response
        resp[2] = 0x00;
        resp[3] = 12; // XOR-MAPPED-ADDRESS attribute length
        resp[4..8].copy_from_slice(&magic);
        resp[8..20].copy_from_slice(&buf[8..20]); // Transaction ID

        // XOR-MAPPED-ADDRESS (0x0020)
        resp[20] = 0x00;
        resp[21] = 0x20;
        resp[22] = 0x00;
        resp[23] = 8;
        resp[24] = 0x00;
        resp[25] = 0x01; // IPv4
        resp[26..28].copy_from_slice(&xor_port.to_be_bytes());
        resp[28] = octets[0] ^ magic[0];
        resp[29] = octets[1] ^ magic[1];
        resp[30] = octets[2] ^ magic[2];
        resp[31] = octets[3] ^ magic[3];

        let _ = socket.send_to(&resp, from).await;
    }
}

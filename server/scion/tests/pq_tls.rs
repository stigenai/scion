//! The aws-lc-rs provider negotiates the hybrid post-quantum group by default.
//! ring cannot do this, so a regression to ring fails here.

use std::sync::Arc;

use rustls::crypto::aws_lc_rs::default_provider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection};

fn pump(from: &mut rustls::Connection, to: &mut rustls::Connection) {
    let mut buf = Vec::new();
    while from.wants_write() {
        from.write_tls(&mut buf).expect("write_tls");
    }
    let mut rd = buf.as_slice();
    while !rd.is_empty() {
        to.read_tls(&mut rd).expect("read_tls");
        to.process_new_packets().expect("process_new_packets");
    }
}

#[test]
fn handshake_negotiates_x25519mlkem768() {
    let provider = Arc::new(default_provider());
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("cert");
    let cert = CertificateDer::from(ck.cert.der().to_vec());
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der()));

    let server_cfg = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .expect("server cert");
    let mut roots = RootCertStore::empty();
    roots.add(cert).expect("root");
    let client_cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_root_certificates(roots)
        .with_no_client_auth();

    let name = ServerName::try_from("localhost").expect("name");
    let mut client: rustls::Connection = ClientConnection::new(Arc::new(client_cfg), name)
        .expect("client")
        .into();
    let mut server: rustls::Connection = ServerConnection::new(Arc::new(server_cfg)).expect("server").into();

    for _ in 0..8 {
        if !client.is_handshaking() && !server.is_handshaking() {
            break;
        }
        pump(&mut client, &mut server);
        pump(&mut server, &mut client);
    }

    for conn in [&client, &server] {
        let group = conn.negotiated_key_exchange_group().expect("group");
        assert_eq!(group.name(), rustls::NamedGroup::X25519MLKEM768);
    }
}

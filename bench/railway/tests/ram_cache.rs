#[path = "../src/ram.rs"]
mod ram;

use defuse_elastic::io::LocalIo;
use hero::cancellation::CancellationToken;

#[tokio::test]
async fn evicted_pages_return_capacity_to_other_sessions() {
    const PAGE: usize = 4096;
    let shared = ram::RamIo::budget(PAGE * 2);
    let first = ram::RamIo::new(shared.clone());
    let second = ram::RamIo::new(shared.clone());
    let token = CancellationToken::new();
    let one = first.create_new("frames", &token).await.unwrap();
    let two = second.create_new("frames", &token).await.unwrap();
    one.write_at(0, &[19; PAGE * 2], &token).await.unwrap();
    assert_eq!(shared.available_permits(), 0);

    assert!(one.discard_range(0, PAGE as u64, &token).await.unwrap());
    two.write_at(0, &[41; PAGE], &token).await.unwrap();
    let mut contents = [0; PAGE * 2];
    assert_eq!(
        one.read_at(0, &mut contents, &token).await.unwrap(),
        PAGE * 2
    );
    assert_eq!(&contents[..PAGE], &[0; PAGE]);
    assert_eq!(&contents[PAGE..], &[19; PAGE]);
}

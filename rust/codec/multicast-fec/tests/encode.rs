use multicast_fec::{Code, Encoder};

#[test]
fn full_and_shortened_byte_vectors() {
    let mut encoder = Encoder::new(Code::new(2, 1, 1).unwrap()).unwrap();
    for line in include_str!("vectors/k2-r1.txt")
        .lines()
        .filter(|s| !s.starts_with('#'))
    {
        let fields: Vec<_> = line.split_whitespace().collect();
        let n: usize = fields[0].parse().unwrap();
        for (index, hex) in fields[1..=n].iter().enumerate() {
            let byte = u8::from_str_radix(hex, 16).unwrap();
            assert_eq!(encoder.push(&[byte]).unwrap(), index as u8);
        }
        let mut repairs = Vec::new();
        assert_eq!(
            encoder.finish(|i, cell| repairs.push((i, cell.to_vec()))),
            n as u8
        );
        assert_eq!(
            repairs,
            [(
                fields[n + 1].parse().unwrap(),
                vec![u8::from_str_radix(fields[n + 2], 16).unwrap()]
            )]
        );
    }
    assert_eq!(encoder.finish(|_, _| panic!("empty block")), 0);
}

#[test]
fn proportional_repairs_and_rejected_pushes() {
    let code = Code::new(16, 2, 4).unwrap();
    let mut encoder = Encoder::new(code).unwrap();
    for (n, repairs) in [(1, 1), (9, 2), (16, 2)] {
        for i in 0..n {
            assert!(encoder.push(&[99; 3]).is_err());
            assert_eq!(encoder.push(&[i; 4]).unwrap(), i);
        }
        if n == 16 {
            assert!(encoder.push(&[99; 4]).is_err());
        }
        assert_eq!(encoder.len(), n);
        let mut indices = Vec::new();
        assert_eq!(encoder.finish(|i, _| indices.push(i)), n);
        assert_eq!(indices, (16..16 + repairs).collect::<Vec<_>>());
        assert!(encoder.is_empty());
    }
}

#[test]
fn checked_profile_limits() {
    for (k, r, c) in [
        (0, 1, 1),
        (1, 0, 1),
        (1, 1, 0),
        (254, 2, 1),
        (255, 255, 1),
        (1, 1, usize::MAX),
    ] {
        assert!(Code::new(k, r, c).is_err());
    }
    assert!(Code::new(254, 1, 1).is_ok());
}

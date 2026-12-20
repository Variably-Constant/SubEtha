//! The `Marshal` trait - the type-system contract for "this value can
//! cross an address-space boundary byte-identically."
//!
//! `Marshal` is strictly stronger than `Send`. A `Send` value can
//! travel between threads inside one process, where pointers and
//! references mean the same thing in both threads. A `Marshal` value
//! can travel between *processes* (or be serialized to disk and read
//! back), where pointers into the originating process's heap, file
//! descriptors, and any other resource handle that means different
//! things in different address spaces are forbidden.
//!
//! # The contract
//!
//! - [`Marshal::PAYLOAD_BYTES`] is the exact byte width of the
//!   marshaled form.
//! - [`Marshal::marshal`] writes exactly `PAYLOAD_BYTES` into a
//!   caller-supplied buffer.
//! - [`Marshal::unmarshal`] reads exactly `PAYLOAD_BYTES` and
//!   reconstructs a value byte-identical to the original.
//! - Round-tripping: `unmarshal(&buf)` after `marshal(&v, &mut buf)`
//!   produces a value indistinguishable from `v` for every value `v`.
//!
//! # Implementing it
//!
//! The trait is `unsafe` to implement: the implementer asserts that every
//! byte of the marshaled form is position-independent across address
//! spaces, which the compiler cannot check. A type holding a `Box<u8>`
//! whose `marshal` copies the box's raw bytes compiles and crashes at
//! runtime.
//!
//! # Auto-impls
//!
//! Impls are provided for the fixed-width integer types from `u8`/`i8`
//! to `u128`/`i128`, `f32`, `f64`, `bool`, `()`, `[T; N]` where
//! `T: Marshal + Copy + Default`, and pairs `(A, B)` of `Marshal` types.
//! These cover the common case (move a `u64` job ID, an `[u8; 48]`
//! argument blob, a `(u32, u32)` pair) without requiring any unsafe code
//! at the call site.
//!
//! # Closures across processes
//!
//! A closure does not cross: its code is a function pointer and its
//! captures are of any type. `subetha_cxc::pass_registry` runs closures
//! every process registered under the same id, with their arguments
//! serialized beside the id; it does not use `Marshal`.

use core::fmt;

/// Error returned when [`Marshal::unmarshal`] cannot reconstruct a
/// value from the source buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarshalError {
    /// The source buffer is shorter than `PAYLOAD_BYTES`.
    ShortBuffer { expected: usize, got: usize },
    /// The source bytes do not encode a valid value of this type
    /// (e.g. a `bool` byte that is neither 0 nor 1).
    InvalidEncoding,
}

impl fmt::Display for MarshalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortBuffer { expected, got } => {
                write!(f, "Marshal source buffer too short: expected {expected} bytes, got {got}")
            }
            Self::InvalidEncoding => write!(f, "Marshal source bytes do not encode a valid value"),
        }
    }
}

impl std::error::Error for MarshalError {}

/// Type-system contract for "this value can be flattened into a
/// fixed-size byte payload and reconstructed byte-identically in
/// another address space."
///
/// See the [module docs](self) for the full contract.
///
/// # Safety
///
/// Implementer asserts that:
/// - [`marshal`](Self::marshal) writes exactly `PAYLOAD_BYTES` into
///   the destination buffer.
/// - [`unmarshal`](Self::unmarshal) reads exactly `PAYLOAD_BYTES`
///   from the source buffer.
/// - Round-tripping is byte-identical and value-identical for every
///   valid value of the type.
/// - The marshaled bytes contain no pointers, references, file
///   descriptors, or other handles that mean different things in
///   different address spaces.
/// - An override of [`marshal_prefix`](Self::marshal_prefix) writes the
///   bytes [`marshal`](Self::marshal) writes at those positions.
pub unsafe trait Marshal: Sized {
    /// Exact byte width of the marshaled form.
    const PAYLOAD_BYTES: usize;

    /// Write the marshaled form of `self` into `dst`.
    ///
    /// `dst.len()` must be at least `PAYLOAD_BYTES`; implementations
    /// write to `dst[..PAYLOAD_BYTES]` and leave any remaining bytes
    /// unmodified. Panics on a short buffer.
    fn marshal(&self, dst: &mut [u8]);

    /// Read the marshaled form from `src` and reconstruct the value.
    ///
    /// `src.len()` must be at least `PAYLOAD_BYTES`; implementations
    /// read from `src[..PAYLOAD_BYTES]`. Returns
    /// [`MarshalError::ShortBuffer`] on a short buffer and
    /// [`MarshalError::InvalidEncoding`] when the bytes do not encode
    /// a valid value (e.g. an out-of-range discriminant).
    fn unmarshal(src: &[u8]) -> Result<Self, MarshalError>;

    /// Write the first `dst.len()` bytes of the marshaled form, or all of
    /// it when it is shorter, leaving the rest of `dst` unmodified.
    ///
    /// The provided body builds the whole form, on the stack up to 256
    /// bytes and in a heap buffer above that. A long form that starts with
    /// something it can write directly overrides this, as arrays and pairs
    /// do, so its first bytes do not cost an encoding of the rest.
    #[inline]
    fn marshal_prefix(&self, dst: &mut [u8]) {
        let mut small = [0u8; 256];
        let mut large = Vec::new();
        let encoded: &mut [u8] = if Self::PAYLOAD_BYTES <= small.len() {
            &mut small[..Self::PAYLOAD_BYTES]
        } else {
            large.resize(Self::PAYLOAD_BYTES, 0);
            &mut large
        };
        self.marshal(encoded);
        let n = dst.len().min(encoded.len());
        dst[..n].copy_from_slice(&encoded[..n]);
    }
}

/// The first 4 bytes of `value`'s marshaled form as a little-endian
/// `u32`, zero-filled when the form is shorter.
#[inline]
pub fn encoded_prefix<T: Marshal>(value: &T) -> u32 {
    let mut bytes = [0u8; 4];
    value.marshal_prefix(&mut bytes);
    u32::from_le_bytes(bytes)
}

// ---------------------------------------------------------------
// Primitive impls. Each is sound because the type's bytes are
// position-independent: an integer's bit pattern means the same
// thing in every address space.
// ---------------------------------------------------------------

macro_rules! impl_marshal_for_primitive {
    ($t:ty, $bytes:expr) => {
        // SAFETY: $t has no internal pointers or handles; its raw
        // bytes are position-independent across address spaces.
        // Little-endian encoding is canonical and stable.
        unsafe impl Marshal for $t {
            const PAYLOAD_BYTES: usize = $bytes;

            fn marshal(&self, dst: &mut [u8]) {
                let bytes = self.to_le_bytes();
                dst[..$bytes].copy_from_slice(&bytes);
            }

            fn unmarshal(src: &[u8]) -> Result<Self, MarshalError> {
                if src.len() < $bytes {
                    return Err(MarshalError::ShortBuffer {
                        expected: $bytes,
                        got: src.len(),
                    });
                }
                let mut buf = [0u8; $bytes];
                buf.copy_from_slice(&src[..$bytes]);
                Ok(<$t>::from_le_bytes(buf))
            }
        }
    };
}

impl_marshal_for_primitive!(u8, 1);
impl_marshal_for_primitive!(u16, 2);
impl_marshal_for_primitive!(u32, 4);
impl_marshal_for_primitive!(u64, 8);
impl_marshal_for_primitive!(u128, 16);
impl_marshal_for_primitive!(i8, 1);
impl_marshal_for_primitive!(i16, 2);
impl_marshal_for_primitive!(i32, 4);
impl_marshal_for_primitive!(i64, 8);
impl_marshal_for_primitive!(i128, 16);
impl_marshal_for_primitive!(f32, 4);
impl_marshal_for_primitive!(f64, 8);

// SAFETY: bool's two valid bit patterns are 0 and 1; the encoding
// rejects any other byte.
unsafe impl Marshal for bool {
    const PAYLOAD_BYTES: usize = 1;
    fn marshal(&self, dst: &mut [u8]) {
        dst[0] = u8::from(*self);
    }
    fn unmarshal(src: &[u8]) -> Result<Self, MarshalError> {
        if src.is_empty() {
            return Err(MarshalError::ShortBuffer { expected: 1, got: 0 });
        }
        match src[0] {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(MarshalError::InvalidEncoding),
        }
    }
}

// SAFETY: () has no bytes.
unsafe impl Marshal for () {
    const PAYLOAD_BYTES: usize = 0;
    fn marshal(&self, _dst: &mut [u8]) {}
    fn unmarshal(_src: &[u8]) -> Result<Self, MarshalError> { Ok(()) }
}

// SAFETY: an array of Marshal is Marshal: the concatenation of each
// element's bytes is position-independent if every element is.
unsafe impl<T: Marshal + Copy + Default, const N: usize> Marshal for [T; N] {
    const PAYLOAD_BYTES: usize = T::PAYLOAD_BYTES * N;
    fn marshal(&self, dst: &mut [u8]) {
        for (i, item) in self.iter().enumerate() {
            let off = i * T::PAYLOAD_BYTES;
            item.marshal(&mut dst[off..off + T::PAYLOAD_BYTES]);
        }
    }
    fn unmarshal(src: &[u8]) -> Result<Self, MarshalError> {
        let need = T::PAYLOAD_BYTES * N;
        if src.len() < need {
            return Err(MarshalError::ShortBuffer { expected: need, got: src.len() });
        }
        let mut out = [T::default(); N];
        for (i, slot) in out.iter_mut().enumerate() {
            let off = i * T::PAYLOAD_BYTES;
            *slot = T::unmarshal(&src[off..off + T::PAYLOAD_BYTES])?;
        }
        Ok(out)
    }
    #[inline]
    fn marshal_prefix(&self, dst: &mut [u8]) {
        if T::PAYLOAD_BYTES == 0 {
            return;
        }
        for (item, chunk) in self.iter().zip(dst.chunks_mut(T::PAYLOAD_BYTES)) {
            item.marshal_prefix(chunk);
        }
    }
}

// SAFETY: tuple of two Marshal values is Marshal by component-wise
// concatenation; same argument as the array impl.
unsafe impl<A: Marshal, B: Marshal> Marshal for (A, B) {
    const PAYLOAD_BYTES: usize = A::PAYLOAD_BYTES + B::PAYLOAD_BYTES;
    fn marshal(&self, dst: &mut [u8]) {
        self.0.marshal(&mut dst[..A::PAYLOAD_BYTES]);
        self.1.marshal(&mut dst[A::PAYLOAD_BYTES..A::PAYLOAD_BYTES + B::PAYLOAD_BYTES]);
    }
    fn unmarshal(src: &[u8]) -> Result<Self, MarshalError> {
        let need = A::PAYLOAD_BYTES + B::PAYLOAD_BYTES;
        if src.len() < need {
            return Err(MarshalError::ShortBuffer { expected: need, got: src.len() });
        }
        let a = A::unmarshal(&src[..A::PAYLOAD_BYTES])?;
        let b = B::unmarshal(&src[A::PAYLOAD_BYTES..need])?;
        Ok((a, b))
    }
    #[inline]
    fn marshal_prefix(&self, dst: &mut [u8]) {
        self.0.marshal_prefix(dst);
        if let Some(rest) = dst.get_mut(A::PAYLOAD_BYTES..) {
            self.1.marshal_prefix(rest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip<T: Marshal + PartialEq + std::fmt::Debug>(v: T) {
        let mut buf = vec![0u8; T::PAYLOAD_BYTES];
        v.marshal(&mut buf);
        let back = T::unmarshal(&buf).unwrap();
        assert_eq!(v, back);
    }

    #[test] fn u8_round_trip()   { round_trip(0u8); round_trip(255u8); }
    #[test] fn u32_round_trip()  { round_trip(0u32); round_trip(u32::MAX); round_trip(0xDEAD_BEEFu32); }
    #[test] fn u64_round_trip()  { round_trip(0u64); round_trip(u64::MAX); round_trip(0xCAFEBABE_DEADBEEFu64); }
    #[test] fn i64_round_trip()  { round_trip(i64::MIN); round_trip(0i64); round_trip(i64::MAX); }
    #[test] fn f64_round_trip()  { round_trip(0.0_f64); round_trip(-1.5_f64); round_trip(f64::INFINITY); }
    #[test] fn bool_round_trip() { round_trip(true); round_trip(false); }
    #[test] fn unit_round_trip() { round_trip(()); }

    #[test]
    fn array_round_trip() {
        round_trip([1u8, 2, 3, 4]);
        round_trip([0u64; 8]);
        round_trip([0xDEAD_BEEF_CAFE_BABE_u64, 0x1234_5678_9ABC_DEF0]);
    }

    #[test]
    fn tuple_round_trip() {
        round_trip((42u32, 7u64));
        round_trip((true, 99i32));
    }

    #[test]
    fn nested_array_in_tuple() {
        let v: (u32, [u8; 16]) = (0xCAFEBABE, [9; 16]);
        round_trip(v);
    }

    #[test]
    fn bool_rejects_invalid_byte() {
        match bool::unmarshal(&[42u8]) {
            Err(MarshalError::InvalidEncoding) => {}
            other => panic!("expected InvalidEncoding, got {other:?}"),
        }
    }

    #[test]
    fn short_buffer_rejected() {
        match u64::unmarshal(&[0u8; 3]) {
            Err(MarshalError::ShortBuffer { expected: 8, got: 3 }) => {}
            other => panic!("expected ShortBuffer{{expected:8,got:3}}, got {other:?}"),
        }
    }

    #[test]
    fn payload_bytes_constants_match_sizes() {
        assert_eq!(u8::PAYLOAD_BYTES, 1);
        assert_eq!(u32::PAYLOAD_BYTES, 4);
        assert_eq!(u64::PAYLOAD_BYTES, 8);
        assert_eq!(u128::PAYLOAD_BYTES, 16);
        assert_eq!(<[u64; 8]>::PAYLOAD_BYTES, 64);
        assert_eq!(<(u32, u64)>::PAYLOAD_BYTES, 12);
    }

    #[test]
    fn encoded_prefix_takes_the_first_four_bytes() {
        assert_eq!(encoded_prefix(&0x1122_3344_u32), 0x1122_3344);
        assert_eq!(encoded_prefix(&0x1122_3344_5566_7788_u64), 0x5566_7788);
    }

    #[test]
    fn encoded_prefix_zero_fills_a_short_form() {
        assert_eq!(encoded_prefix(&()), 0);
        assert_eq!(encoded_prefix(&0xAB_u8), 0xAB);
        assert_eq!(encoded_prefix(&0xABCD_u16), 0xABCD);
    }

    /// In memory `(u8, u32)` holds three padding bytes after the `u8`; its
    /// marshaled form holds none.
    #[test]
    fn encoded_prefix_reads_a_pair_without_its_padding() {
        assert_eq!(encoded_prefix(&(0xAB_u8, 0x0403_0201_u32)), 0x0302_01AB);
    }

    /// Takes the provided `marshal_prefix`, past its stack buffer.
    #[derive(Clone, Copy)]
    struct Long([u8; 300]);

    // SAFETY: the form is the array's.
    unsafe impl Marshal for Long {
        const PAYLOAD_BYTES: usize = 300;
        fn marshal(&self, dst: &mut [u8]) {
            self.0.marshal(dst);
        }
        fn unmarshal(src: &[u8]) -> Result<Self, MarshalError> {
            <[u8; 300]>::unmarshal(src).map(Self)
        }
    }

    #[test]
    fn encoded_prefix_of_a_long_form_is_its_first_bytes() {
        let mut bytes = [0x11_u8; 300];
        bytes[..4].copy_from_slice(&[1, 2, 3, 4]);
        assert_eq!(encoded_prefix(&bytes), 0x0403_0201);
        assert_eq!(encoded_prefix(&Long(bytes)), 0x0403_0201);
    }

    /// `marshal_prefix` writes what `marshal` writes, at every length up to
    /// past the end of the form, and nothing beyond it.
    fn prefix_agrees_with_the_form<T: Marshal>(value: &T) {
        let mut form = vec![0u8; T::PAYLOAD_BYTES];
        value.marshal(&mut form);
        for len in 0..=T::PAYLOAD_BYTES + 2 {
            let mut dst = vec![0xEE_u8; len];
            value.marshal_prefix(&mut dst);
            let written = len.min(T::PAYLOAD_BYTES);
            assert_eq!(&dst[..written], &form[..written], "at length {len}");
            assert!(dst[written..].iter().all(|&b| b == 0xEE), "past the form at length {len}");
        }
    }

    #[test]
    fn marshal_prefix_agrees_with_marshal() {
        prefix_agrees_with_the_form(&());
        prefix_agrees_with_the_form(&true);
        prefix_agrees_with_the_form(&0xAB_u8);
        prefix_agrees_with_the_form(&0x1122_3344_5566_7788_u64);
        prefix_agrees_with_the_form(&u128::MAX);
        prefix_agrees_with_the_form(&-1.5_f64);
        prefix_agrees_with_the_form(&[(); 3]);
        prefix_agrees_with_the_form(&[0x1122_u16, 0x3344, 0x5566]);
        prefix_agrees_with_the_form(&(0xAB_u8, 0x0403_0201_u32));
        prefix_agrees_with_the_form(&((), 0x0403_0201_u32));
        prefix_agrees_with_the_form(&((0xAB_u8, 0xCDEF_u16), [1_u8, 2, 3]));
        prefix_agrees_with_the_form(&[(0xAB_u8, 0xCDEF_u16); 4]);
        let mut long = [0_u8; 300];
        for (i, byte) in long.iter_mut().enumerate() {
            *byte = i as u8;
        }
        prefix_agrees_with_the_form(&long);
        prefix_agrees_with_the_form(&Long(long));
    }
}

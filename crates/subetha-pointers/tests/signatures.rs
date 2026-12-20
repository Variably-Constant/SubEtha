//! Each pointer type's `SIGNATURE` names the one axis its payload rides on.

use subetha_core::{Axis, AxisMask};
use subetha_pointers::adaptive_cheri_pointer::{ReadableCapability, WritableCapability};
use subetha_pointers::adaptive_rasp_batch::RaspBatch;
use subetha_pointers::bloom_pointer::{BloomCascade, BloomPointer};
use subetha_pointers::cardinality_pointer::CardinalityPointer;
use subetha_pointers::k_tower_pointer::{KTower2, KTower3};
use subetha_pointers::kstep_pointer::KStepPointer;
use subetha_pointers::self_desc_pointer::SelfDescPointer;
use subetha_pointers::umbra_pointer::UmbraPointer;
use subetha_pointers::versioned_pointer::{
    HlcVersionedPointer, VectorClockPointer, VersionedPointer,
};

fn only(axis: Axis) -> AxisMask {
    AxisMask::from_axes(&[axis])
}

#[test]
fn every_pointer_type_declares_its_axis() {
    assert_eq!(UmbraPointer::<u64>::SIGNATURE, only(Axis::ContentPrefix));
    assert_eq!(BloomPointer::<u64>::SIGNATURE, only(Axis::ContentPrefix));
    assert_eq!(BloomCascade::<u64>::SIGNATURE, only(Axis::ContentPrefix));
    assert_eq!(CardinalityPointer::<u64>::SIGNATURE, only(Axis::ContentPrefix));
    assert_eq!(KStepPointer::<u64>::SIGNATURE, only(Axis::Stride));
    assert_eq!(KTower2::<u64>::SIGNATURE, only(Axis::Segmented));
    assert_eq!(KTower3::<u64>::SIGNATURE, only(Axis::Segmented));
    assert_eq!(SelfDescPointer::<u64>::SIGNATURE, only(Axis::TypeTag));
    assert_eq!(VersionedPointer::<u64>::SIGNATURE, only(Axis::Version));
    assert_eq!(HlcVersionedPointer::<u64>::SIGNATURE, only(Axis::Version));
    assert_eq!(VectorClockPointer::<u64, 3>::SIGNATURE, only(Axis::Version));
    assert_eq!(ReadableCapability::<'_, u64>::SIGNATURE, only(Axis::Bounds));
    assert_eq!(WritableCapability::<'_, u64>::SIGNATURE, only(Axis::Bounds));
    assert_eq!(RaspBatch::<u64>::SIGNATURE, only(Axis::Bounds));
}

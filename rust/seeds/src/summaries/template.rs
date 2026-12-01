//! Reusable statistical structures. Types and counts are PAC plan parameters.
use crate::{Document, Error, Field, doc};

// A 24-bit ordinal addresses 2^24 events, one more than a uint(3) count.
pub(super) const COUNT_BYTES: u16 = crate::storage::HOUR_ORDINAL_BYTES + 1;

pub fn summary_template() -> Result<Document, Error> {
    let count = |name| Field::new(name).r#type("uint").size(COUNT_BYTES);
    let parameter = |name| Field::new(name).r#type("any");
    let mut library = doc::new("summary").field(count("count"));
    for class in ["numeric", "real", "temporal", "boolean", "categories"] {
        library = library.field(Field::new(class).array_object(class));
    }
    library = library.field(Field::new("counts").array("uint").element_size(COUNT_BYTES));
    // Floating accumulators retain their compensation state; integer widths
    // and signedness are parameters, never additional authored Definitions.
    for class in ["numeric", "real", "temporal"] {
        library = library
            .definition(class)
            .field(count("count"))
            .field(count("null_count"))
            .field(parameter("min"))
            .field(parameter("max"));
        if class != "temporal" {
            library = library
                .field(parameter("sum"))
                .field(Field::new("overflow").r#type("bool"));
            if class == "real" {
                library = library.field(count("nonfinite_count")).field(Field::new("compensation").r#type("float").size(8));
            }
        }
    }
    library
        .definition("boolean")
        .field(count("count"))
        .field(count("null_count"))
        .field(count("true_count"))
        .definition("categories")
        .field(count("count"))
        .field(count("null_count"))
        .select(0)
        .sign()
}

//! Field shapes belong to a Definition. ID zero leaves the original predicate unresolved.
use crate::{Error, error};
use pil_codec::api::{NativeValue, PillView};
use std::collections::HashMap;

// Populated non-text values have no text initial or length band.
pub(crate) const NON_TEXT: u8 = 231;

// Fold before classifying so strings equal under Trunk collation have identical attributes.
pub(crate) fn attribute(text: &str) -> u8 {
    let text = pil_codec::text::fold(text);
    if text.is_empty() {
        return 2;
    }
    let initial = match text.chars().find(|c| c.is_alphanumeric()) {
        Some(c @ '0'..='9') => c as u8 - b'0',
        Some(c @ 'a'..='z') => 10 + c as u8 - b'a',
        Some(_) => 36,
        None => 37,
    };
    let band = [8, 16, 64, 256, 1024].partition_point(|&end| text.len() > end) as u8;
    3 + 38 * band + initial
}

#[derive(Clone, Default)]
pub(crate) struct Shapes {
    pub(crate) width: usize,
    signatures: Vec<u8>,
    #[cfg(feature = "planner-lab")]
    pub(crate) bands: Option<crate::planner_lab::numeric_bands::Bands>,
}
pub(crate) struct ShapeWriter {
    ids: HashMap<Vec<u8>, u16>,
    key: Vec<u8>,
}

impl Shapes {
    pub(crate) fn len(&self) -> usize {
        self.signatures.len().checked_div(self.width).unwrap_or(0)
    }
    pub(crate) fn writer(&self) -> ShapeWriter {
        let ids = self
            .signatures
            .chunks(self.width.max(1))
            .enumerate()
            .map(|(i, s)| (s.to_vec(), (i + 1) as u16))
            .collect();
        ShapeWriter {
            ids,
            key: Vec::with_capacity(self.width),
        }
    }
    pub(crate) fn intern(
        &mut self,
        row: &PillView<'_>,
        writer: &mut ShapeWriter,
        remaining_bytes: &mut usize,
    ) -> Result<u16, Error> {
        let width = row.prescription().definition().fields().len();
        if self.width == 0 {
            self.width = width;
            #[cfg(feature = "planner-lab")]
            {
                self.bands =
                    crate::planner_lab::numeric_bands::Bands::for_import(row.prescription())?;
            }
        }
        if width != self.width {
            return Err(error("shape width differs from Definition"));
        }
        if width == 0 {
            return Ok(0);
        }
        let key = &mut writer.key;
        key.clear();
        for ordinal in 0..width {
            let code = match row.native_value(ordinal)? {
                NativeValue::Scalar(pil_codec::Value::Absent) => 0,
                NativeValue::Scalar(pil_codec::Value::Null)
                | NativeValue::Composite(ciborium::Value::Null) => 1,
                NativeValue::Scalar(pil_codec::Value::String(text)) => attribute(text),
                NativeValue::Composite(ciborium::Value::Text(text)) => attribute(&text),
                #[cfg(feature = "planner-lab")]
                NativeValue::Scalar(pil_codec::Value::F64(v)) => self
                    .bands
                    .as_ref()
                    .filter(|b| usize::from(b.field) == ordinal)
                    .map_or(NON_TEXT, |b| b.code(v)),
                _ => NON_TEXT,
            };
            key.push(code);
        }
        if let Some(&id) = writer.ids.get(key.as_slice()) {
            return Ok(id);
        }
        let Ok(id) = u16::try_from(self.len() + 1) else {
            return Ok(0);
        };
        if width > *remaining_bytes {
            return Ok(0);
        }
        *remaining_bytes -= width;
        self.signatures.extend_from_slice(key);
        writer.ids.insert(key.clone(), id);
        Ok(id)
    }
    pub(crate) fn signature(&self, id: u16) -> Option<&[u8]> {
        if self.width == 0 {
            return None;
        }
        let start = usize::from(id.checked_sub(1)?) * self.width;
        self.signatures.get(start..start + self.width)
    }
    pub(crate) fn encode(&self) -> Vec<u8> {
        // Signatures follow Definition ordinals. A separate field table would duplicate them.
        let mut out = (self.width as u32).to_le_bytes().to_vec();
        #[cfg(feature = "planner-lab")]
        if let Some(bands) = &self.bands {
            out[3] |= 0x80;
            bands.encode(&mut out);
        }
        out.extend_from_slice(&self.signatures);
        out
    }
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let (width, signatures) = bytes
            .split_at_checked(4)
            .ok_or_else(|| error("missing shape width"))?;
        let width = u32::from_le_bytes(width.try_into().unwrap()) as usize;
        #[cfg(feature = "planner-lab")]
        let (width, bands, signatures) = if width & (1 << 31) != 0 {
            let (bands, tail) = crate::planner_lab::numeric_bands::Bands::decode(signatures)?;
            (width & !(1 << 31), Some(bands), tail)
        } else {
            (width, None, signatures)
        };
        let max_code = NON_TEXT;
        #[cfg(feature = "planner-lab")]
        let max_code = if bands.is_some() {
            crate::planner_lab::numeric_bands::LAST
        } else {
            max_code
        };
        if width == 0
            || width > usize::from(u16::MAX) + 1
            || signatures.len() % width != 0
            || signatures.len() / width > usize::from(u16::MAX)
            || signatures.iter().any(|&code| code > max_code)
        {
            return Err(error("invalid shape directory"));
        }
        Ok(Self {
            width,
            signatures: signatures.to_vec(),
            #[cfg(feature = "planner-lab")]
            bands,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folded_equals_share_attributes_and_null_absence_empty_stay_distinct() {
        assert_eq!(attribute(""), 2);
        assert_eq!(attribute("Straße"), attribute("STRASSE"));
        assert_eq!(attribute("#John"), attribute("#jane"));
        assert_ne!(attribute("john"), attribute("main st"));
        assert_ne!(attribute("john"), attribute("john is here"));
        assert!(attribute("...") > 2);
    }

    #[test]
    fn shape_ids_survive_directory_round_trip() {
        let bytes = [2, 0, 0, 0, 0, 1, 1, 0, 2, 2];
        let s = Shapes::decode(&bytes).unwrap();
        assert_eq!(s.encode(), bytes);
        assert_eq!(s.signature(0), None);
        assert_eq!(s.signature(1), Some([0, 1].as_slice()));
        assert_eq!(s.signature(2), Some([1, 0].as_slice()));
        assert_eq!(s.signature(3), Some([2, 2].as_slice()));
        assert_eq!(s.signature(4), None);
        assert_eq!(s.writer().ids.len(), 3);
        assert!(Shapes::decode(&bytes[..9]).is_err());
    }
}

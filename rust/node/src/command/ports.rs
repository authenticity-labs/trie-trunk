//! CLI adapters for DOC inspection and the shared Trunk onboarding workflow.
use crate::Result;
use data_seeds::ports::{profile_limits, Ports, format::Profile, import::Mapping};
use std::io::{BufRead, BufReader, Read, Write};

fn profile(path: &str) -> Result<Profile> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(32769)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 32768 {
        return Err("Format profile exceeds 32 KiB".into());
    }
    Ok(serde_json::from_slice(&bytes)?)
}
pub(super) fn run(
    args: &[String],
    input: impl BufRead,
    output: &mut impl Write,
    diagnostics: &mut impl Write,
) -> Result<()> {
    if let [action, token, flag, path] = args
        && matches!(action.as_str(), "status" | "cancel")
    {
        let mut conn = match flag.as_str() {
            "--dir" => crate::cli::Connection::open(Some(path.into()), None)?,
            "--socket" => crate::cli::Connection::open(None, Some(path.into()))?,
            _ => return Err(ONBOARD_HELP.into()),
        };
        let op = if action == "status" {
            "progress"
        } else {
            "cancel"
        };
        writeln!(
            output,
            "{}",
            conn.call(serde_json::json!({"op":op,"token":token}))?
        )?;
        return Ok(());
    }
    if let [action, rest @ ..] = args
        && matches!(action.as_str(), "import" | "sample")
    {
        return onboard(action, rest, input, output, diagnostics);
    }
    match args{
        [op,path] if op=="inspect"=>inspect(path,input,output,None),
        [op,path,flag,file] if op=="inspect"&&flag=="--profile"=>inspect(path,input,output,Some(profile(file)?)),
        [op,path] if op=="review"=>review(path,input,output,false),
        [op,path,flag] if op=="review"&&flag=="--rx"=>review(path,input,output,true),
        _=>Err("Expected ports inspect <file|-> [--profile file.json] or ports review <mapping.json|-> [--rx]".into()),
    }
}
fn inspect(
    path: &str,
    input: impl BufRead,
    output: &mut impl Write,
    profile: Option<Profile>,
) -> Result<()> {
    let sample = if path == "-" {
        Ports.sample_with(input, profile_limits(), None, profile)?
    } else {
        let file = std::fs::File::open(path)?;
        let length = file.metadata()?.len();
        Ports.sample_with(
            BufReader::new(file),
            profile_limits(),
            Some(length),
            profile,
        )?
    };
    serde_json::to_writer(&mut *output, &sample)?;
    writeln!(output)?;
    Ok(())
}
fn review(path: &str, input: impl BufRead, output: &mut impl Write, rx: bool) -> Result<()> {
    let mut bytes = Vec::new();
    if path == "-" {
        input.take((1 << 20) + 1).read_to_end(&mut bytes)?;
    } else {
        std::fs::File::open(path)?
            .take((1 << 20) + 1)
            .read_to_end(&mut bytes)?;
    }
    if bytes.len() > 1 << 20 {
        return Err("Import mapping exceeds 1 MiB".into());
    }
    let mapping: Mapping = serde_json::from_slice(&bytes)?;
    if rx {
        output.write_all(mapping.prepare()?.document.bytes()?)?;
    } else {
        serde_json::to_writer(&mut *output, &Ports.review(&mapping)?)?;
        writeln!(output)?;
    }
    Ok(())
}

const ONBOARD_HELP: &str = "trunk ports sample|import FILE|- --scope CACHE/SERVICE/RESOURCE/TYPE --mapping FILE --dir DIRECTORY|--socket SOCKET
trunk ports sample|import FILE|- --resume TOKEN --dir DIRECTORY|--socket SOCKET
trunk ports status|cancel TOKEN --dir DIRECTORY|--socket SOCKET
Both sample and import register the Definition and the state trie assessed from every input record. Import also publishes history.
Event mapping: time_field and time_format, with optional format, log, annotations or reviewed fields.
Review embedded_format proposals in the import mapping, e.g. {\"format\":{\"kind\":\"jsonl\",\"embedded\":{\"payload\":\"json\"}}}. Embedded formats: json, xml, yaml, toml, csv. Nested mappings use field names. Native structures are inferred directly.
Object mapping: object_key, optional namespace for non-UUID keys, and timestamp_ms (source field) or first_time_ms and records_per_hour.";

fn onboard(
    action: &str,
    args: &[String],
    mut input: impl BufRead,
    output: &mut impl Write,
    diagnostics: &mut impl Write,
) -> Result<()> {
    use serde_json::json;
    use std::{fs::File, io::Seek};
    if args.iter().any(|a| a == "--help") {
        writeln!(output, "{ONBOARD_HELP}")?;
        return Ok(());
    }
    let (path, args) = args.split_first().ok_or(ONBOARD_HELP)?;
    let (mut dir, mut socket, mut scope, mut mapping) = (None, None, None, None);
    let mut resume = None;
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        let value = args.next().ok_or(ONBOARD_HELP)?;
        match flag.as_str() {
            "--dir" => dir = Some(value.into()),
            "--socket" => socket = Some(value.into()),
            "--scope" => scope = Some(value),
            "--mapping" => mapping = Some(value),
            "--resume" => resume = Some(value),
            _ => return Err(ONBOARD_HELP.into()),
        }
    }
    let mut conn = crate::cli::Connection::open(dir, socket)?;
    let state = if let Some(token) = resume {
        if mapping.is_some() || scope.is_some() {
            return Err("A resumed upload uses its original mapping and scope".into());
        }
        Some(conn.call(json!({"op":"progress","token":token}))?)
    } else {
        None
    };
    let uploading = state.as_ref().is_none_or(|s| s["state"] == "uploading");
    let token = if uploading {
        let mut file = if path == "-" {
            let mut tmp = tempfile::tempfile()?;
            std::io::copy(&mut input, &mut tmp)?;
            tmp.rewind()?;
            tmp
        } else {
            File::open(path)?
        };
        let size = file.metadata()?.len();
        let token = if let Some(token) = resume {
            if state.as_ref().unwrap()["expected"] != size {
                return Err("Source length differs from the original upload".into());
            }
            token.to_string()
        } else {
            let parts: Vec<_> = scope.ok_or(ONBOARD_HELP)?.split('/').collect();
            let [cache, service, resource, kind] = parts.as_slice() else {
                return Err(ONBOARD_HELP.into());
            };
            if parts.iter().any(|p| p.is_empty()) {
                return Err(ONBOARD_HELP.into());
            }
            let mapping: serde_json::Value = serde_json::from_reader(
                File::open(mapping.ok_or(ONBOARD_HELP)?)?.take((1 << 20) + 1),
            )?;
            let destination = json!({"cache":cache,"service":service,"resource":resource,"resource_type":kind,"file":format!("{kind}.rx")});
            let response = conn.call(
                json!({"op":"upload","mapping":mapping,"destination":destination,"bytes":size}),
            )?;
            let token = response["token"]
                .as_str()
                .ok_or("Missing upload token")?
                .to_owned();
            writeln!(diagnostics, "Upload token {token}")?;
            diagnostics.flush()?;
            token
        };
        let mut buffer = vec![0; 256 << 10];
        let mut offset = 0;
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            let receipt = conn
                .call(json!({"op":"append","token":token,"bytes":&buffer[..n],"offset":offset}))?;
            offset += n;
            if !receipt["received"]
                .as_u64()
                .is_some_and(|n| n >= offset as u64 && n <= size)
            {
                return Err("Unexpected upload offset".into());
            }
        }
        token
    } else {
        resume.unwrap().to_string()
    };
    conn.call(json!({"op":action,"token":token}))?;
    loop {
        let state = conn.call(json!({"op":"progress","token":token}))?;
        if state["done"] == true {
            if let Some(error) = state["error"].as_str() {
                return Err(error.to_owned().into());
            }
            serde_json::to_writer(&mut *output, &state["result"])?;
            writeln!(output)?;
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

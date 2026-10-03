use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub struct Command {
    pub svc: Value,
    #[serde(default)]
    pub data: Value,
}

pub fn quality(id: u32) -> Result<(&'static str, &'static str)> {
    match id {
        1 => Ok(("hd", "high")),
        2 => Ok(("original", "ori")),
        3 => Ok(("hd", "normal")),
        4 => Ok(("sd", "low")),
        10 => Ok(("hd4k", "high_4000")),
        11 => Ok(("hd8k", "high_8000")),
        _ => bail!("Unsupported stream quality {id}"),
    }
}

pub fn reply(svc: impl Into<Value>, result: i64, data: Value) -> Value {
    json!({"SVC":svc.into(),"RESULT":result,"DATA":data})
}

pub fn bridge_packet(svc: impl Into<Value>, data: Value) -> Result<Message> {
    let svc = svc.into();
    if let Some(number) = svc.as_u64() {
        let number = u32::try_from(number)?;
        let mut packet = vec![0; 24];
        serde_json::to_writer(&mut packet, &data)?;
        let length = u32::try_from(packet.len() - 20)?;
        packet[..4].copy_from_slice(&number.to_le_bytes());
        packet[8..12].copy_from_slice(&length.to_le_bytes());
        packet[16..20].copy_from_slice(&(number ^ length).to_le_bytes());
        packet[20..24].copy_from_slice(&(length - 4).to_le_bytes());
        Ok(Message::Binary(packet.into()))
    } else {
        Ok(Message::Text(reply(svc, 0, data).to_string().into()))
    }
}

fn rename(data: &mut Value, fields: &[(&str, &str)]) {
    if let Some(object) = data.as_object_mut() {
        for &(old, new) in fields {
            if let Some(value) = object.remove(old) {
                object.insert(new.to_owned(), value);
            }
        }
    }
}

pub fn native_reply(mut message: Value) -> Option<Value> {
    let service = message["SVC"].take();
    let result = message["RESULT"].as_i64()?;
    let mut data = message["DATA"].take();
    let number = match service.as_str()? {
        "FLASH_LOGIN" => 41,
        "CERTTICKETEX" => 39,
        "MODECHANGE" => 35,
        "ITEMINFO" => 42,
        "NOTIFY" => 43,
        "JOINCH_COMMON" | "JOINCH_FLASHPLAYER" => {
            rename(&mut data, &[("pAddInfo", "ADDINFO")]);
            4
        }
        "GETCHINFOEX" => {
            rename(
                &mut data,
                &[
                    ("acBjId", "BJID"),
                    ("uiBroadNo", "BNO"),
                    ("uiParentNo", "PARENTBNO"),
                    ("acNotice", "NOTICE"),
                    ("acMemo", "MEMO"),
                    ("acTitle", "TITLE"),
                    ("iCategory", "CATE"),
                    ("uiChatIp", "CHATIP"),
                    ("iChatPort", "CHATPORT"),
                    ("iChatRoomNo", "CHATNO"),
                    ("siWidth", "WIDTH"),
                    ("siHeight", "HEIGHT"),
                    ("siRate", "RATE"),
                    ("siDevType", "DEVTYPE"),
                    ("llStartTime", "STARTTIME"),
                    ("uiOptFlag", "OPT"),
                    ("siMinAge", "MINAGE"),
                    ("acLangType", "LANGTYPE"),
                ],
            );
            5
        }
        "SETCHINFOEX" | "SETCHINFO" => {
            rename(
                &mut data,
                &[
                    ("iCategory", "CATE"),
                    ("acNotice", "NOTICE"),
                    ("acMemo", "MEMO"),
                    ("Title", "TITLE"),
                    ("uiOptFlag", "OPT"),
                    ("siMinAge", "MINAGE"),
                    ("acLangType", "LANGTYPE"),
                ],
            );
            20
        }
        "GETUSERCNTEX" => {
            rename(
                &mut data,
                &[
                    ("uiParentBroadNo", "PARENTBNO"),
                    ("uiJoinChPCUser", "JOINCHPC"),
                    ("uiJoinChMBUser", "JOINCHMB"),
                    ("uiMainChPCUser", "MAINCHPC"),
                    ("uiMainChMBUser", "MAINCHMB"),
                    ("uiSubChPCUser", "SUBCHPC"),
                    ("uiSubChMBUser", "SUBCHMB"),
                    ("uiMainMBHitUser", "MAINHITMB"),
                    ("uiMainPCHitUser", "MAINHITPC"),
                    ("uiSubPCHitUser", "SUBHITPC"),
                    ("uiSubMBHitUser", "SUBHITMB"),
                ],
            );
            17
        }
        "CLOSECH" => {
            rename(
                &mut data,
                &[("iEndingType", "TYPE"), ("pcEndingMsg", "MSG")],
            );
            6
        }
        "GETADVLINK" => {
            rename(
                &mut data,
                &[("iAdvLinkCnt", "CNT"), ("pAdvLinkDat", "AVDDATA")],
            );
            9
        }
        "GETBJADCON" => {
            rename(
                &mut data,
                &[("iBJAdConData", "DATA"), ("pBJAdConData", "DATA")],
            );
            19
        }
        "BCONT_STATE" => {
            rename(
                &mut data,
                &[
                    ("iBcontState", "STATE"),
                    ("iBcontExpired", "EXPIRED"),
                    ("iBcontDelay", "DELAY"),
                    ("iBcontType", "BTYPE"),
                ],
            );
            14
        }
        "WAITBJSESS" => 44,
        "QUERYPOSTADV" => 36,
        "TRANSLATED_TITLES" => {
            rename(&mut data, &[("pcTitles", "title")]);
            117
        }
        "GATEERROR" => 39,
        "CENTERERROR" => 4,
        other => {
            let number: u32 = other.parse().ok()?;
            if let Some(bypass) = data["bypass"].as_str() {
                data = serde_json::from_str(bypass.trim_end_matches('\0')).ok()?;
            }
            match number {
                101 => 48,
                102 | 111 | 114 | 115 => number,
                _ => return None,
            }
        }
    };
    Some(reply(number, result, data))
}

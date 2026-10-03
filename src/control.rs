use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};
use std::fmt::Write;
use tokio_tungstenite::tungstenite::Message;

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub struct Command {
    pub svc: Value,
    #[serde(default)]
    pub data: Value,
}

pub fn reply(svc: impl Into<Value>, result: i64, data: Value) -> Value {
    json!({"SVC":svc.into(),"RESULT":result,"DATA":data})
}

pub fn bridge_text(svc: &str, data: Value) -> Message {
    Message::Text(reply(svc, 0, data).to_string().into())
}

pub fn bridge_binary(svc: u32, data: &Value) -> Result<Message> {
    let mut packet = vec![0; 24];
    serde_json::to_writer(&mut packet, data)?;
    let length = u32::try_from(packet.len() - 20)?;
    packet[..4].copy_from_slice(&svc.to_le_bytes());
    packet[8..12].copy_from_slice(&length.to_le_bytes());
    packet[16..20].copy_from_slice(&(svc ^ length).to_le_bytes());
    packet[20..24].copy_from_slice(&(length - 4).to_le_bytes());
    Ok(Message::Binary(packet.into()))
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
    let message = message.as_object_mut()?;
    let service = message.remove("SVC")?;
    let result = message.get("RESULT")?.as_i64()?;
    let mut data = message.remove("DATA").unwrap_or_default();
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
        "SETCHINFOEX" => {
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
                &[("iAdvLinkCnt", "CNT"), ("pAdvLinkDat", "ADVDATA")],
            );
            9
        }
        "GETBJADCON" => {
            rename(&mut data, &[("iBJAdConData", "LEN")]);
            // 에이전트 JS가 decodeURIComponent 후 파싱
            if let Some(object) = data.as_object_mut()
                && let Some(content) = object.remove("pBJAdConData")
            {
                let content = match content {
                    Value::String(content) => content,
                    other => other.to_string(),
                };
                object.insert("DATA".to_owned(), percent_encode(&content).into());
            }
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
        other => match other.parse::<u32>() {
            Ok(number @ (101 | 102 | 111 | 114 | 115)) => {
                if let Some(bypass) = data["bypass"].as_str() {
                    let bypass = bypass.replace('\0', "");
                    // 에이전트 JS가 111만 문자열 DATA를 JSON.parse
                    data = if number == 111 {
                        bypass.into()
                    } else {
                        serde_json::from_str(&bypass).ok()?
                    };
                }
                if number == 101 { 48 } else { number }
            }
            // 에이전트 JS는 오류 응답의 SVC와 무관하게 입장 요청을 거부
            _ if result < 0 => 4,
            _ => return None,
        },
    };
    Some(reply(number, result, data))
}

fn percent_encode(text: &str) -> String {
    text.bytes()
        .fold(String::with_capacity(text.len()), |mut encoded, byte| {
            if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                encoded.push(char::from(byte));
            } else {
                let _ = write!(encoded, "%{byte:02X}");
            }
            encoded
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_object_bridge_messages_are_ignored_without_panicking() {
        for message in [json!([]), json!(false), json!("error"), json!(1)] {
            assert!(native_reply(message).is_none());
        }
        let login = native_reply(json!({"SVC":"FLASH_LOGIN","RESULT":0})).unwrap();
        assert_eq!(login, json!({"SVC":41,"RESULT":0,"DATA":null}));
    }

    #[test]
    fn bypass_extension_data_stays_a_json_string_for_the_agent() {
        let bypass = "{\"a\":1}\0\0";
        let extension = native_reply(json!({"SVC":"111","RESULT":0,"DATA":{"bypass":bypass}}));
        assert_eq!(extension.unwrap()["DATA"], "{\"a\":1}");
        let notice = native_reply(json!({"SVC":"102","RESULT":0,"DATA":{"bypass":bypass}}));
        assert_eq!(notice.unwrap()["DATA"], json!({"a":1}));
    }

    #[test]
    fn bj_ad_content_is_percent_encoded_for_decode_uri_component() {
        let reply = native_reply(json!({
            "SVC":"GETBJADCON","RESULT":0,
            "DATA":{"iBJAdConData":9,"pBJAdConData":"{\"u\":\"50%\"}"},
        }))
        .unwrap();
        assert_eq!(
            reply["DATA"],
            json!({"LEN":9,"DATA":"%7B%22u%22%3A%2250%25%22%7D"})
        );
    }

    #[test]
    fn unmapped_bridge_errors_reject_the_pending_join() {
        let error = native_reply(json!({"SVC":"CONNECTCENTER","RESULT":-1,"DATA":{}}));
        assert_eq!(error.unwrap()["SVC"], 4);
        assert!(native_reply(json!({"SVC":"CONNECTCENTER","RESULT":0})).is_none());
    }
}

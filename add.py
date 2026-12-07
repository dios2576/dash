import streamlit as st
import pandas as pd
import datetime
import json
import time
import os
import glob
import re
from collections import deque
import paho.mqtt.client as mqtt
import paho.mqtt.publish as publish

# -------------------------------------------------------------------
# 1. 페이지 기본 설정
# -------------------------------------------------------------------
st.set_page_config(
    page_title="AI 아쿠아포닉스 통합 대시보드",
    page_icon="🐟🌿",
    layout="wide"
)

st.markdown("""
    <style>
    .status-dot-green {
        height: 12px; width: 12px; background-color: #28a745;
        border-radius: 50%; display: inline-block; margin-right: 5px;
    }
    .status-dot-red {
        height: 12px; width: 12px; background-color: #dc3545;
        border-radius: 50%; display: inline-block; margin-right: 5px;
    }
    .c4-highlight {
        background-color: #f8d7da; border: 2px solid #dc3545; color: #721c24;
        padding: 12px; border-radius: 8px; font-weight: bold; margin-bottom: 10px;
    }
    .work-mode-banner {
        background-color: #fff3cd; border: 2px solid #ffc107; color: #856404;
        padding: 10px 14px; border-radius: 8px; font-weight: bold; margin-bottom: 12px;
    }
    </style>
""", unsafe_allow_html=True)

# -------------------------------------------------------------------
# 2. MQTT 실시간 수신 (수질·식물) 및 공유 저장소
# -------------------------------------------------------------------
DEFAULT_BROKER = "broker.emqx.io"
CSV_LOG_FILE = "aquaponics_sensor_log.csv"
DEFAULT_FISH_DATA_ROOT = "./fish_data"    # 어류 날짜 폴더들이 모여있는 기본 루트 경로
DEFAULT_PLANT_DATA_ROOT = "./plant_data"  # 식물 날짜 폴더들이 모여있는 기본 루트 경로

BASE_FISH_NAMES = ["A", "B", "C", "F", "G"]
FISH_EXCLUSIONS = {"C": "20261126"}
MANUAL_WORK_TIMEOUT_SEC = 3600  # 1시간(60분) 자동 해제

SUBSCRIBE_TOPICS = [
    "aqua/fish/water/state",
    "aqua/fish/water/alert",
    "aqua/fish/water/measure",
    "aqua/plant/sensors",
    "aquaponics/fish/temp",
    "aquaponics/fish/ph",
    "aquaponics/fish/ec",
]


@st.cache_resource
def get_store():
    return {
        "connected": False,
        "error": None,
        "last_raw": None,
        "ts": {},
        "history": deque(maxlen=300),
        "water_state": {
            "level": None,
            "active_alerts": [],
            "state": "IDLE",
            "mode": "approve",
            "pending_approval": False,
            "pending_detail": None,
            "blocked": [],
            "tank_level_ok": None,
            "topup_24h_l": 0.0,
            "manual_age_h": {},
            "ec": None,
            "irrigation": {},
            "treated": [],
            "work_mode": False,
            "behavior_suppressed": False,
            "behavior_status": "정상",
            "active_fish_names": None,
        },
        "alerts": {},
        "measures": {
            "water_temp": None,
            "ph": None,
            "nh3_nh4": None,
            "nh3_free": None,
            "no2": None,
            "no3": None,
            "ec": None,
            "soil_moisture": None,
            "soil_temp": None,
            "soil_ec": None,
            "air_temp": None,
            "air_hum": None,
            "lux": None
        },
        "local_work_until": None,
        "last_event_date": None,
    }


store = get_store()


def get_effective_fish_names(s, target_ymd: str = None) -> list[str]:
    w = s["water_state"]
    if isinstance(w.get("active_fish_names"), list) and w["active_fish_names"]:
        return [str(x) for x in w["active_fish_names"]]
    ymd = target_ymd or s.get("last_event_date") or datetime.datetime.now().strftime("%Y%m%d")
    active = []
    for name in BASE_FISH_NAMES:
        excl_from = FISH_EXCLUSIONS.get(name)
        if excl_from and ymd >= excl_from:
            continue
        active.append(name)
    return active


def is_work_mode_active(s) -> tuple[bool, int]:
    now = time.time()
    local_until = s.get("local_work_until")
    if local_until is not None and now >= local_until:
        s["local_work_until"] = None
        local_until = None

    w = s["water_state"]
    engine_work = bool(w.get("work_mode"))
    engine_rem = int(w.get("work_mode_remaining_s") or 0)
    local_rem = max(0, int(local_until - now)) if local_until else 0

    if local_until is not None or engine_work:
        return True, max(local_rem, engine_rem)
    return False, 0


def is_behavior_suppressed_now(s) -> bool:
    work_on, _ = is_work_mode_active(s)
    w = s["water_state"]
    wc_active = w.get("state") not in ("IDLE", "HALT", None)
    return work_on or bool(w.get("behavior_suppressed")) or wc_active


def record_sensor_log(s):
    now_str = datetime.datetime.now().strftime("%H:%M:%S")
    full_ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    m = s["measures"]
    row = {
        "시간": now_str,
        "수온(°C)": m["water_temp"],
        "pH": m["ph"],
        "EC(mS/cm)": m["ec"],
    }
    s["history"].append(row)

    file_exists = os.path.isfile(CSV_LOG_FILE)
    try:
        with open(CSV_LOG_FILE, "a", encoding="utf-8-sig") as f:
            if not file_exists:
                f.write("timestamp,water_temp,ph,ec,nh3_nh4,no2,no3,soil_moisture,soil_temp,soil_ec,air_temp,air_hum,lux\n")
            f.write(
                f"{full_ts},{m['water_temp'] if m['water_temp'] is not None else ''},"
                f"{m['ph'] if m['ph'] is not None else ''},"
                f"{m['ec'] if m['ec'] is not None else ''},"
                f"{m['nh3_nh4'] if m['nh3_nh4'] is not None else ''},"
                f"{m['no2'] if m['no2'] is not None else ''},"
                f"{m['no3'] if m['no3'] is not None else ''},"
                f"{m['soil_moisture'] if m['soil_moisture'] is not None else ''},"
                f"{m['soil_temp'] if m['soil_temp'] is not None else ''},"
                f"{m['soil_ec'] if m['soil_ec'] is not None else ''},"
                f"{m['air_temp'] if m['air_temp'] is not None else ''},"
                f"{m['air_hum'] if m['air_hum'] is not None else ''},"
                f"{m['lux'] if m['lux'] is not None else ''}\n"
            )
    except Exception:
        pass


@st.cache_resource
def start_mqtt_listener(broker_host):
    s = get_store()

    def on_connect(client, userdata, flags, rc, *args):
        s["connected"] = (rc == 0)
        if rc == 0:
            s["error"] = None
            for t in SUBSCRIBE_TOPICS:
                client.subscribe(t, qos=1)

    def on_disconnect(client, userdata, *args):
        s["connected"] = False

    def on_message(client, userdata, msg):
        topic = msg.topic
        raw = msg.payload.decode("utf-8", errors="ignore").strip()
        s["last_raw"] = f"{topic}: {raw[:80]}"
        s["ts"][topic] = time.time()

        data = None
        try:
            data = json.loads(raw)
        except Exception:
            data = None

        if topic == "aqua/fish/water/state" and isinstance(data, dict):
            s["water_state"].update(data)
            if "work_mode" in data and not data["work_mode"]:
                if s.get("local_work_until") and time.time() >= s["local_work_until"]:
                    s["local_work_until"] = None
            if "active_alerts" in data and isinstance(data["active_alerts"], list):
                current_ids = set()
                for al in data["active_alerts"]:
                    if isinstance(al, str):
                        current_ids.add(al)
                        s["alerts"].setdefault(al, {"rule": al, "severity": "warning", "action": "-"})
                    elif isinstance(al, dict):
                        aid = al.get("alert_id") or al.get("rule")
                        if aid:
                            current_ids.add(aid)
                            s["alerts"][aid] = al
                for old_id in list(s["alerts"].keys()):
                    if old_id not in current_ids:
                        del s["alerts"][old_id]

        elif topic == "aqua/fish/water/alert" and isinstance(data, dict):
            aid = data.get("alert_id") or data.get("rule")
            if aid:
                if data.get("cleared", False):
                    s["alerts"].pop(aid, None)
                else:
                    s["alerts"][aid] = data

        elif topic == "aqua/fish/water/measure" and isinstance(data, dict):
            metric = data.get("metric")
            val = data.get("value")
            if metric and val is not None:
                try:
                    s["measures"][metric] = float(val)
                    s["ts"][metric] = time.time()
                    record_sensor_log(s)
                except ValueError:
                    pass
            if data.get("nh3_free") is not None:
                try:
                    s["measures"]["nh3_free"] = float(data["nh3_free"])
                except ValueError:
                    pass

        elif topic == "aqua/plant/sensors" and isinstance(data, dict):
            updated = False
            for k in ["soil_moisture", "soil_temp", "soil_ec", "air_temp", "air_hum", "lux"]:
                if data.get(k) is not None:
                    try:
                        s["measures"][k] = float(data[k])
                        s["ts"][k] = time.time()
                        updated = True
                    except ValueError:
                        pass
            if updated:
                record_sensor_log(s)

        elif topic in ["aquaponics/fish/temp", "aquaponics/fish/ph", "aquaponics/fish/ec"]:
            topic_map = {
                "aquaponics/fish/temp": "water_temp",
                "aquaponics/fish/ph": "ph",
                "aquaponics/fish/ec": "ec"
            }
            map_k = topic_map[topic]
            try:
                s["measures"][map_k] = float(raw)
                s["ts"][map_k] = time.time()
                record_sensor_log(s)
            except ValueError:
                pass

    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
    except AttributeError:
        client = mqtt.Client()

    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect
    try:
        client.connect(broker_host, 1883, 60)
        client.loop_start()
    except Exception as e:
        s["error"] = f"MQTT 연결 실패 ({broker_host}): {e}"
    return client


# -------------------------------------------------------------------
# 2-B. 어류 비전 24시간 지연 로컬 데이터 로더 (JSONL / JPG / MP4)
# -------------------------------------------------------------------
def list_available_dates(base_root: str) -> list[str]:
    """base_root 하위의 8자리 날짜 폴더(YYYYMMDD) 목록을 정렬해 반환합니다."""
    if not base_root or not os.path.isdir(base_root):
        return []
    dates = set()
    base_name = os.path.basename(os.path.normpath(base_root))
    if re.fullmatch(r"\d{8}", base_name):
        dates.add(base_name)
    for name in os.listdir(base_root):
        full_path = os.path.join(base_root, name)
        if os.path.isdir(full_path) and re.fullmatch(r"\d{8}", name):
            dates.add(name)
    return sorted(dates)


def format_ymd_label(ymd: str) -> str:
    """'20261118' -> '2026-11-18 (11/18)' 형태로 변환"""
    if len(ymd) == 8 and ymd.isdigit():
        return f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]} ({ymd[4:6]}/{ymd[6:8]})"
    return ymd


def parse_iso_ts(ts_str: str):
    if not ts_str or not isinstance(ts_str, str):
        return None
    try:
        dt = datetime.datetime.fromisoformat(ts_str)
        if dt.tzinfo is not None:
            dt = dt.astimezone().replace(tzinfo=None)
        return dt
    except Exception:
        return None


def resolve_date_folder(base_root: str, target_ymd: str):
    if not base_root or not os.path.isdir(base_root):
        return None

    chosen_ymd = target_ymd
    outer_dir = os.path.join(base_root, chosen_ymd)
    if not os.path.isdir(outer_dir):
        if os.path.basename(os.path.normpath(base_root)) == chosen_ymd:
            outer_dir = base_root
        else:
            candidates = list_available_dates(base_root)
            if not candidates:
                return None
            chosen_ymd = candidates[-1]
            outer_dir = os.path.join(base_root, chosen_ymd)

    inner_dir = os.path.join(outer_dir, chosen_ymd)
    if not os.path.isdir(inner_dir):
        inner_dir = outer_dir

    return {
        "ymd": chosen_ymd,
        "outer_dir": outer_dir,
        "inner_dir": inner_dir,
        "disease_dir": os.path.join(inner_dir, "disease"),
        "disease_raw_dir": os.path.join(outer_dir, "disease_raw"),
        "fish1_dir": os.path.join(inner_dir, "fish1"),
        "fish2_dir": os.path.join(inner_dir, "fish2"),
        "note_file": os.path.join(outer_dir, "특이사항.txt"),
    }


def extract_dt_from_filename(fname: str, default_ymd: str):
    m = re.search(r"(\d{8})[_-](\d{6})", fname)
    if m:
        try:
            return datetime.datetime.strptime(f"{m.group(1)}_{m.group(2)}", "%Y%m%d_%H%M%S")
        except ValueError:
            pass
    m2 = re.search(r"(\d{8})[_-](\d{4})", fname)
    if m2:
        try:
            return datetime.datetime.strptime(f"{m2.group(1)}_{m2.group(2)}", "%Y%m%d_%H%M")
        except ValueError:
            pass
    m3 = re.search(r"(\d{6})", fname)
    if m3 and len(default_ymd) == 8:
        try:
            return datetime.datetime.strptime(f"{default_ymd}_{m3.group(1)}", "%Y%m%d_%H%M%S")
        except ValueError:
            pass
    return None


def load_delayed_fish_vision(base_root: str, virtual_now: datetime.datetime):
    target_ymd = virtual_now.strftime("%Y%m%d")
    paths = resolve_date_folder(base_root, target_ymd)

    result = {
        "loaded": False,
        "ymd": target_ymd,
        "virtual_now": virtual_now,
        "paths": paths,
        "note_text": "",
        "vision_state": "ok",
        "fish_sessions": {},
        "disease_events": [],
        "disease_photos": [],
        "behavior_metrics": [],
        "behavior_alerts": {},
        "feed_event": None,
        "fish1_latest_img": None,
        "fish2_latest_img": None,
        "fish1_videos": [],
        "fish2_videos": [],
    }

    if not paths:
        return result

    result["loaded"] = True
    actual_ymd = paths["ymd"]
    result["ymd"] = actual_ymd

    try:
        cutoff_dt = datetime.datetime.strptime(
            f"{actual_ymd} {virtual_now.strftime('%H:%M:%S')}", "%Y%m%d %H:%M:%S"
        )
    except ValueError:
        cutoff_dt = virtual_now
    result["virtual_now"] = cutoff_dt

    if os.path.isfile(paths["note_file"]):
        try:
            with open(paths["note_file"], "r", encoding="utf-8") as f:
                result["note_text"] = f.read().strip()
        except Exception:
            try:
                with open(paths["note_file"], "r", encoding="cp949") as f:
                    result["note_text"] = f.read().strip()
            except Exception:
                pass

    msg_jsonl = os.path.join(paths["disease_dir"], f"disease_messages_{actual_ymd}.jsonl")
    if os.path.isfile(msg_jsonl):
        try:
            with open(msg_jsonl, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    topic = rec.get("topic", "")
                    payload = rec.get("payload") if isinstance(rec.get("payload"), dict) else rec
                    if payload.get("test") is True:
                        continue
                    ev_dt = parse_iso_ts(payload.get("ts"))
                    if ev_dt and ev_dt > cutoff_dt:
                        continue

                    if topic == "aqua/fish/disease/daily" or payload.get("type") == "fish_daily":
                        fn = payload.get("name")
                        if fn and fn != "_tank":
                            sess = result["fish_sessions"].setdefault(fn, {})
                            sess.update({
                                "name": fn,
                                "ts": payload.get("ts", "-"),
                                "session": payload.get("last_session", "-"),
                                "label": payload.get("label") or payload.get("status_code"),
                                "status_text": payload.get("text") or payload.get("status"),
                                "suspect": bool(payload.get("suspect", False)),
                                "provisional": bool(payload.get("provisional", True)),
                                "label_status": "confirmed" if not payload.get("provisional", True) else "unconfirmed",
                            })

                    elif topic == "aqua/fish/disease/chart" or payload.get("type") == "chart_event":
                        result["disease_events"].append(payload)
                        fn = payload.get("name")
                        ev_code = payload.get("event_code")
                        if fn and fn != "_tank":
                            sess = result["fish_sessions"].setdefault(fn, {"name": fn})
                            sess["ts"] = payload.get("ts", sess.get("ts", "-"))
                            sess["session"] = payload.get("session", sess.get("session", "-"))
                            if ev_code == "suspect_start":
                                sess["suspect"] = True
                                sess["label"] = payload.get("label", "unknown")
                                sess["status_text"] = payload.get("text", "질병 의심")
                                sess["provisional"] = bool(payload.get("provisional", True))
                            elif ev_code == "suspect_clear":
                                sess["suspect"] = False
                                sess["label"] = "no_change"
                                sess["status_text"] = payload.get("text", "변형 이상 없음")
                        elif fn == "_tank" and ev_code == "suspect_clear":
                            for k_fn in result["fish_sessions"]:
                                result["fish_sessions"][k_fn]["suspect"] = False

                    elif topic == "aqua/fish/disease/photo" or payload.get("type") == "photo":
                        sess_id = payload.get("session", "")
                        fn = payload.get("name", "")
                        photo_fname = f"{sess_id}_{fn}.jpg"
                        p1 = os.path.join(paths["disease_dir"], "photo", photo_fname)
                        p2 = os.path.join(paths["disease_raw_dir"], "disease_photo", actual_ymd, photo_fname)
                        img_path = p1 if os.path.isfile(p1) else (p2 if os.path.isfile(p2) else None)
                        result["disease_photos"].append({
                            "ts": payload.get("ts", "-"),
                            "name": fn,
                            "session": sess_id,
                            "label": payload.get("label", "-"),
                            "event_id": payload.get("event_id", "-"),
                            "img_path": img_path,
                            "b64_data": payload.get("data"),
                        })
        except Exception:
            pass

    raw_sess_file = os.path.join(paths["disease_raw_dir"], "disease_session", f"{actual_ymd}.json")
    if os.path.isfile(raw_sess_file):
        try:
            with open(raw_sess_file, "r", encoding="utf-8") as f:
                raw_sessions = json.load(f)
            if isinstance(raw_sessions, list):
                for item in raw_sessions:
                    ev_dt = parse_iso_ts(item.get("ts"))
                    if ev_dt and ev_dt > cutoff_dt:
                        continue
                    fn = item.get("name")
                    if fn and fn != "_tank":
                        sess = result["fish_sessions"].setdefault(fn, {"name": fn})
                        sess.update(item)
        except Exception:
            pass

    for cam_key, cam_dir in [("fish1", paths["fish1_dir"]), ("fish2", paths["fish2_dir"])]:
        if not os.path.isdir(cam_dir):
            continue

        vs_file = os.path.join(cam_dir, f"vision_state_{actual_ymd}.jsonl")
        if os.path.isfile(vs_file):
            try:
                with open(vs_file, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        rec = json.loads(line)
                        payload = rec.get("payload") if isinstance(rec.get("payload"), dict) else rec
                        ev_dt = parse_iso_ts(payload.get("ts"))
                        if ev_dt and ev_dt > cutoff_dt:
                            continue
                        if payload.get("state"):
                            result["vision_state"] = payload["state"]
            except Exception:
                pass

        bm_file = os.path.join(cam_dir, f"behavior_metric_{actual_ymd}.jsonl")
        if os.path.isfile(bm_file):
            try:
                with open(bm_file, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        rec = json.loads(line)
                        topic = rec.get("topic", "")
                        payload = rec.get("payload") if isinstance(rec.get("payload"), dict) else rec
                        ev_dt = parse_iso_ts(payload.get("ts"))
                        if ev_dt and ev_dt > cutoff_dt:
                            continue

                        if payload.get("type") == "feed_event":
                            result["feed_event"] = payload
                        elif topic == "aqua/fish/behavior/alert" or payload.get("rule"):
                            akey = f"{payload.get('name', payload.get('id', 'tank'))}_{payload.get('rule')}"
                            ev = payload.get("evidence", {})
                            if ev.get("cleared") or payload.get("cleared"):
                                result["behavior_alerts"].pop(akey, None)
                            else:
                                result["behavior_alerts"][akey] = payload
                        elif payload.get("metric") and payload.get("id") == "tank":
                            result["behavior_metrics"].append({
                                "cam": cam_key,
                                "ts": payload.get("ts"),
                                "time": ev_dt.strftime("%H:%M") if ev_dt else "",
                                "metric": payload.get("metric"),
                                "value": payload.get("value"),
                            })
            except Exception:
                pass

        jpg_files = sorted(glob.glob(os.path.join(cam_dir, "*.jpg")))
        valid_imgs = []
        for jf in jpg_files:
            fdt = extract_dt_from_filename(os.path.basename(jf), actual_ymd)
            if fdt is None or fdt <= cutoff_dt:
                valid_imgs.append((fdt or datetime.datetime.min, jf))
        if valid_imgs:
            valid_imgs.sort(key=lambda x: x[0])
            result[f"{cam_key}_latest_img"] = valid_imgs[-1][1]

        vid_dir = os.path.join(cam_dir, "video")
        if os.path.isdir(vid_dir):
            vids = sorted(glob.glob(os.path.join(vid_dir, "*.mp4")))
            valid_vids = []
            for vf in vids:
                fdt = extract_dt_from_filename(os.path.basename(vf), actual_ymd)
                if fdt is None or fdt <= cutoff_dt:
                    valid_vids.append(vf)
            result[f"{cam_key}_videos"] = valid_vids

    return result


# -------------------------------------------------------------------
# 3. 사이드바 설정 (실시간 MQTT + 24시간 지연 비전[어류·식물 공통] 제어)
# -------------------------------------------------------------------
st.sidebar.title("⚙️ 대시보드 설정")
broker_input = st.sidebar.text_input("MQTT 브로커 주소 (실시간 센서)", value=DEFAULT_BROKER, key="mqtt_broker")
mqtt_client = start_mqtt_listener(broker_input)

auto_refresh = st.sidebar.toggle("🔄 실시간 자동 새로고침 (10초)", value=False)
st.sidebar.caption("※ 영상 재생·날짜 조회 중에는 끄면 화면이 안정적으로 유지됩니다.")

st.sidebar.markdown("---")
st.sidebar.subheader("🕒 비전(어류·식물) 24시간 지연 설정")
fish_data_root_raw = st.sidebar.text_input(
    "어류 데이터 로컬 폴더 경로",
    value=DEFAULT_FISH_DATA_ROOT,
    help="날짜별 폴더(예: 20261118, 20261119, 20261120)가 들어있는 상위 경로"
)
fish_data_root = fish_data_root_raw.strip().strip('"').strip("'")

# -------------------------------------------------------------------
# 2-C. ????? ?? CSV 24?? ?? ?? (fish_log.csv / plant_log (1).csv)
# -------------------------------------------------------------------
@st.cache_data
def load_sensor_csv(path: str):
    if not path or not os.path.isfile(path):
        return pd.DataFrame()
    try:
        df = pd.read_csv(path)
        if "Record_Type" in df.columns:
            df = df[df["Record_Type"] == "SENSOR"].copy()
        if "KST_Time" in df.columns:
            df["dt"] = pd.to_datetime(df["KST_Time"]).dt.tz_localize(None)
            return df.dropna(subset=["dt"]).sort_values("dt")
    except Exception:
        pass
    return pd.DataFrame()


df_fish_csv = load_sensor_csv("fish_log.csv")
df_plant_csv = load_sensor_csv("plant_log (1).csv")


def get_csv_available_dates() -> list[str]:
    dates = set()
    for _df in (df_fish_csv, df_plant_csv):
        if not _df.empty and "dt" in _df.columns:
            dates.update(_df["dt"].dt.strftime("%Y%m%d").unique().tolist())
    return sorted(dates)


available_dates = sorted(set(list_available_dates(fish_data_root) + list_available_dates(DEFAULT_PLANT_DATA_ROOT) + get_csv_available_dates()))
now_dt = datetime.datetime.now()
yesterday_ymd = (now_dt - datetime.timedelta(days=1)).strftime("%Y%m%d")

date_options = ["AUTO_24H"] + available_dates


def _format_date_option(opt: str) -> str:
    if opt == "AUTO_24H":
        return f"자동 (어제: {format_ymd_label(yesterday_ymd)})"
    return format_ymd_label(opt)


default_date_idx = 1 if (available_dates and yesterday_ymd not in available_dates) else 0

selected_date_opt = st.sidebar.selectbox(
    "조회 날짜 선택 (어류·식물 공통)",
    options=date_options,
    format_func=_format_date_option,
    index=default_date_idx,
    key="fish_selected_date_opt",
    help="fish_data / plant_data 폴더 안의 날짜를 직접 선택하거나 '자동 (어제)'를 선택할 수 있습니다."
)

delay_mode = st.sidebar.radio(
    "지연 시간 기준",
    ["시연용 특정 시각 고정", "자동 (현재 시각 기준)"],
    index=0
)

if selected_date_opt == "AUTO_24H":
    base_date = now_dt.date() - datetime.timedelta(days=1)
else:
    base_date = datetime.datetime.strptime(selected_date_opt, "%Y%m%d").date()

if delay_mode == "시연용 특정 시각 고정":
    demo_time = st.sidebar.time_input(
        "시연 조회 시각 (07:30 ~ 17:30 권장)",
        value=datetime.time(14, 35),
        help="선택한 날짜에서 이 시각까지 누적된 어류·식물 비전 데이터를 표시합니다."
    )
    virtual_fish_now = datetime.datetime.combine(base_date, demo_time)
else:
    virtual_fish_now = datetime.datetime.combine(base_date, now_dt.time())

fish_vision = load_delayed_fish_vision(fish_data_root, virtual_fish_now)

# ??? ?????(virtual_fish_now)? ?? CSV ????? ?? ? ?? ??? ???
if not df_fish_csv.empty:
    f_sub = df_fish_csv[df_fish_csv["dt"] <= virtual_fish_now]
    if f_sub.empty:
        f_sub = df_fish_csv.iloc[:1]
    last_f = f_sub.iloc[-1]
    for col, m_key in [("Water_Temp", "water_temp"), ("pH", "ph"), ("EC", "ec")]:
        if col in last_f and pd.notna(last_f[col]):
            store["measures"][m_key] = float(last_f[col])
            store["ts"][m_key] = time.time()
    if "Tank_Level_OK" in last_f and pd.notna(last_f["Tank_Level_OK"]):
        store["water_state"]["tank_level_ok"] = bool(float(last_f["Tank_Level_OK"]) >= 0.5)
    store["history"].clear()
    for _, r in f_sub.tail(40).iterrows():
        t_str = r["dt"].strftime("%H:%M:%S")
        w_val = float(r["Water_Temp"]) if "Water_Temp" in r and pd.notna(r["Water_Temp"]) else None
        p_val = float(r["pH"]) if "pH" in r and pd.notna(r["pH"]) else None
        e_val = float(r["EC"]) if "EC" in r and pd.notna(r["EC"]) else None
        t_str = r["dt"].strftime("%H:%M:%S")
        w_val = float(r["Water_Temp"]) if "Water_Temp" in r and pd.notna(r["Water_Temp"]) else None
        p_val = float(r["pH"]) if "pH" in r and pd.notna(r["pH"]) else None
        e_val = float(r["EC"]) if "EC" in r and pd.notna(r["EC"]) else None
        store["history"].append({
            "time": t_str, "시간": t_str,
            "water_temp": w_val, "수온(°C)": w_val,
            "ph": p_val, "pH": p_val,
            "ec": e_val, "EC(mS/cm)": e_val,
        })

if not df_plant_csv.empty:
    p_sub = df_plant_csv[df_plant_csv["dt"] <= virtual_fish_now]
    if p_sub.empty:
        p_sub = df_plant_csv.iloc[:1]
    last_p = p_sub.iloc[-1]
    for col, m_key in [
        ("Soil_Moisture", "soil_moisture"), ("Soil_Temp", "soil_temp"),
        ("Soil_EC", "soil_ec"), ("Air_Temp", "air_temp"),
        ("Air_Hum", "air_hum"), ("Lux", "lux")
    ]:
        if col in last_p and pd.notna(last_p[col]):
            store["measures"][m_key] = float(last_p[col])
            store["ts"][m_key] = time.time()

if fish_vision["loaded"]:
    st.sidebar.success(
        f"📂 로드됨: `{format_ymd_label(fish_vision['ymd'])}`\n"
        f"⏱️ 기준 시각: `{fish_vision['virtual_now'].strftime('%Y-%m-%d %H:%M:%S')}`"
    )
else:
    st.sidebar.warning("⚠️ 어류 로컬 폴더를 찾지 못했습니다. `./fish_data` 경로를 확인하세요.")

st.sidebar.markdown("---")
pages = ["통합 개요 (Overview)", "어류·수질 모니터링 (Fish & Water)", "식물 모니터링 (Plant)", "시스템 관리 (Admin)"]
selected_page = st.sidebar.radio("페이지 선택", pages)

st.sidebar.markdown("---")
st.sidebar.write("실시간 MQTT 연결:", "🟢 연결됨" if store["connected"] else "🔴 끊김")
if store["last_raw"]:
    st.sidebar.caption(f"최근 수신: {store['last_raw']}")
if store["error"]:
    st.sidebar.error(store["error"])


def publish_mqtt(topic, payload_dict):
    payload_dict["ts"] = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    payload_dict["device"] = "dashboard"
    mqtt_client.publish(topic, json.dumps(payload_dict, ensure_ascii=False), qos=1)


# -------------------------------------------------------------------
# 4. 헬퍼 함수
# -------------------------------------------------------------------
LEVEL_UI = {
    "normal": ("정상", "🟢", "#d4edda", "#155724"),
    "info": ("정보", "🔵", "#cce5ff", "#004085"),
    "caution": ("주의", "🟡", "#fff3cd", "#856404"),
    "warning": ("경고", "🔴", "#f8d7da", "#721c24"),
    None: ("데이터 대기", "⚪", "#e2e3e5", "#383d41"),
}

SEVERITY_RANK = {"normal": 0, "info": 1, "caution": 2, "warning": 3}


def get_sensor_highest_level(rule_prefixes):
    active = list(store["alerts"].values())
    matched = [
        a for a in active
        if any(str(a.get("rule", "")).startswith(p) for p in rule_prefixes)
    ]
    if not matched:
        return None
    highest = max(matched, key=lambda x: SEVERITY_RANK.get(x.get("severity", "normal"), 0))
    return highest.get("severity")


def is_online(key, timeout=65):
    t = store["ts"].get(key)
    return t is not None and (time.time() - t) < timeout


def last_seen_text(key):
    t = store["ts"].get(key)
    if t is None:
        return "수신 대기"
    diff = int(time.time() - t)
    return f"{diff}초 전 수신"


DISEASE_LABELS = {
    "no_change": "변형 이상 없음 🟢",
    "ich": "백점병 의심 (미검증 참고) 🟡",
    "septicemia": "패혈증(출혈성) 의심 (미검증 참고) 🟡",
    "dropsy": "솔방울병(복수병) 의심 (미검증 참고) 🟡",
    "unknown": "외형 변화 의심 (종류 판단 불가) 🟡",
    "calibrating": "기준 수집 중 ⚪",
    "id_mismatch": "판정 보류 (이름 의심) ⚪",
}

# -------------------------------------------------------------------
# 5. 메인 화면 렌더링 (상단 '작업 중' 버튼 및 상태 바)
# -------------------------------------------------------------------
st.title("🐟🌿 AI 아쿠아포닉스 통합 대시보드")
w_state = store["water_state"]
measures = store["measures"]
active_alerts_list = list(store["alerts"].values())

work_active, work_rem_s = is_work_mode_active(store)
beh_suppressed = is_behavior_suppressed_now(store)

top_col1, top_col2 = st.columns([3, 1])
with top_col1:
    if beh_suppressed:
        rem_min = max(1, (work_rem_s + 59) // 60) if work_active else 30
        reason_txt = f"수동 작업 중 (약 {rem_min}분 뒤 자동 해제)" if work_active else "물갈이(P1→P3) 진행/안정화 중 (완료 후 30분)"
        st.markdown(
            f'<div class="work-mode-banner">🛠️ <b>작업 중</b> — {reason_txt} | '
            f'수면 몰림(C2) 등 행동 경보는 "작업 중"으로 표시되고 경보에서 제외됩니다.</div>',
            unsafe_allow_html=True
        )
with top_col2:
    btn_label = "🛠️ 작업 중: ON (클릭해 끄기)" if work_active else "🛠️ 작업 중 켜기 (1시간 자동해제)"
    btn_type = "primary" if work_active else "secondary"
    if st.button(btn_label, type=btn_type, use_container_width=True, key="global_work_btn"):
        next_state = not work_active
        store["local_work_until"] = (time.time() + MANUAL_WORK_TIMEOUT_SEC) if next_state else None
        w_state["work_mode"] = next_state
        publish_mqtt("aqua/fish/water/request", {"req": "work_mode", "active": next_state})
        st.rerun()

# PAGE 1: 통합 개요
if selected_page == "통합 개요 (Overview)":
    st.header("📊 통합 개요 (Overview)")

    st.subheader("🖥️ 시스템 연결 상태")
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        esp_fish_ok = is_online("aqua/fish/water/state", 90) or is_online("water_temp", 60)
        dot1 = "green" if esp_fish_ok else "red"
        txt1 = f"실시간 정상 ({last_seen_text('water_temp')})" if esp_fish_ok else "수신 대기"
        st.markdown(f'<span class="status-dot-{dot1}"></span> **수질 센서 (실시간)**: {txt1}', unsafe_allow_html=True)
    with c2:
        esp_plant_ok = is_online("aqua/plant/sensors", 310)
        dot2 = "green" if esp_plant_ok else "red"
        txt2 = f"실시간 정상 ({last_seen_text('aqua/plant/sensors')})" if esp_plant_ok else "수신 대기"
        st.markdown(f'<span class="status-dot-{dot2}"></span> **식물 센서 (실시간)**: {txt2}', unsafe_allow_html=True)
    with c3:
        v_state = fish_vision["vision_state"]
        if not fish_vision["loaded"]:
            dot3, v_text = "red", "로컬 폴더 미연결"
        else:
            v_text = "밤 (감지 중지)" if v_state == "night" else f"24시간 지연 배치 ({fish_vision['ymd']} {fish_vision['virtual_now'].strftime('%H:%M')} 기준)"
            dot3 = "green" if v_state in ["ok", "night"] else "red"
        st.markdown(f'<span class="status-dot-{dot3}"></span> **어류 비전**: {v_text}', unsafe_allow_html=True)
    with c4:
        dot4 = "green" if store["connected"] else "red"
        txt4 = "연결됨" if store["connected"] else "끊김"
        st.markdown(f'<span class="status-dot-{dot4}"></span> **MQTT 브로커**: {txt4}', unsafe_allow_html=True)

    st.markdown("---")

    st.subheader("💧 수질 센서 및 시약 현황 (실시간)")
    sc1, sc2, sc3, sc4, sc5 = st.columns(5)

    with sc1:
        t_val = measures["water_temp"]
        t_lvl = get_sensor_highest_level(["R-T", "R-HT", "R-S1"]) or ("normal" if t_val is not None else None)
        lbl, icon, _, _ = LEVEL_UI[t_lvl]
        st.metric("수온", f"{t_val:.1f} °C" if t_val is not None else "수신 대기", f"{icon} {lbl} · {last_seen_text('water_temp')}")

    with sc2:
        p_val = measures["ph"]
        p_lvl = get_sensor_highest_level(["R-PH"]) or ("normal" if p_val is not None else None)
        lbl, icon, _, _ = LEVEL_UI[p_lvl]
        st.metric("pH", f"{p_val:.2f}" if p_val is not None else "수신 대기", f"{icon} {lbl} · {last_seen_text('ph')}")

    with sc3:
        ec_val = w_state.get("ec") if w_state.get("ec") is not None else measures.get("ec")
        ec_lbl = "참고용" if ec_val is not None else "데이터 대기"
        ec_icon = "🔵" if ec_val is not None else "⚪"
        if isinstance(ec_val, dict):
            ec_val = ec_val.get("value")
        st.metric("수질 EC", f"{float(ec_val):.2f} mS/cm" if isinstance(ec_val, (int, float)) else "수신 대기", f"{ec_icon} {ec_lbl} · {last_seen_text('ec')}")

    with sc4:
        n_val = measures["nh3_nh4"]
        n_lvl = get_sensor_highest_level(["R-N"]) or ("normal" if n_val is not None else None)
        lbl, icon, _, _ = LEVEL_UI[n_lvl]
        sub_nh3 = f" (유독 NH3: {measures['nh3_free']:.3f})" if measures["nh3_free"] is not None else ""
        st.metric("암모니아 (TAN)", f"{n_val:.2f} mg/L" if n_val is not None else "미입력", f"{icon} {lbl}{sub_nh3}")

    with sc5:
        no2_val = measures["no2"]
        no3_val = measures["no3"]
        no2_txt = f"NO2: {no2_val:.2f}" if no2_val is not None else "NO2: 미입력"
        no3_txt = f"NO3: {no3_val:.1f}" if no3_val is not None else "NO3: 미입력"
        st.metric("아질산 / 질산", no2_txt, no3_txt)

    st.markdown("---")

    st.subheader("📈 실시간 수질 센서 추이 그래프")
    hist_list = list(store["history"])
    if len(hist_list) >= 2:
        df_hist = pd.DataFrame(hist_list)
        if not df_hist.empty:
            if "시간" not in df_hist.columns:
                for _alt in ("time", "ts", "timestamp"):
                    if _alt in df_hist.columns:
                        df_hist["시간"] = df_hist[_alt]
                        break
            if "시간" in df_hist.columns:
                df_hist = df_hist.set_index("시간")
        g_col1, g_col2, g_col3 = st.columns(3)
        with g_col1:
            st.caption("🌡️ 수온 (°C)")
            st.line_chart(df_hist[["수온(°C)"]].dropna(), height=220)
        with g_col2:
            st.caption("🧪 pH")
            st.line_chart(df_hist[["pH"]].dropna(), height=220)
        with g_col3:
            st.caption("⚡ EC (mS/cm)")
            st.line_chart(df_hist[["EC(mS/cm)"]].dropna(), height=220)
    else:
        st.info("📡 실시간 그래프를 그리기 위해 센서 데이터를 수집 중입니다... (데이터가 2개 이상 쌓이면 자동으로 그래프가 표시됩니다)")

    st.markdown("---")

    st.subheader("🚨 활성 경보 및 조치 안내")
    filtered_alerts = [
        a for a in active_alerts_list
        if not (beh_suppressed and str(a.get("rule", "")) == "C2")
    ]

    other_prefixes = ("R-G", "R-SYS", "R-LV", "C2", "C3", "D1", "C4")
    other_alerts = [a for a in filtered_alerts if str(a.get("rule", "")).startswith(other_prefixes)]

    c4_alerts = [a for a in other_alerts if a.get("rule") == "C4"]
    if c4_alerts:
        for c4 in c4_alerts:
            action_txt = c4.get("action", "수질 및 어류 상태 종합 점검 필요")
            st.markdown(
                f'<div class="c4-highlight">🔴 [복합 주의 경보 C4] 서로 다른 분류의 주의가 2개 이상 동시 발생했습니다! '
                f'— 조치: {action_txt}</div>',
                unsafe_allow_html=True
            )

    if beh_suppressed and (w_state.get("c2_suppressed_active") or fish_vision["behavior_alerts"]):
        st.info("🛠️ **행동 경보 상태: 작업 중** (환수·작업으로 인한 수면 몰림 감지 C2는 현재 경보에서 제외됨)")

    if filtered_alerts:
        alert_rows = []
        for a in filtered_alerts:
            sev = a.get("severity", "info")
            _, icon, _, _ = LEVEL_UI.get(sev, LEVEL_UI[None])
            alert_rows.append({
                "단계": f"{icon} {sev.upper()}",
                "규칙 ID": a.get("rule", "-"),
                "조치 안내 (Action)": a.get("action", "-"),
                "근거 (Evidence)": json.dumps(a.get("evidence", {}), ensure_ascii=False)
            })
        st.dataframe(pd.DataFrame(alert_rows), use_container_width=True)
    else:
        st.success("✅ 현재 활성화된 수질·시스템 경보가 없습니다.")

# PAGE 2: 어류·수질 모니터링
elif selected_page == "어류·수질 모니터링 (Fish & Water)":
    st.header("🐟 어류·수질 모니터링 및 물갈이 제어")

    st.subheader("1. 물갈이 상태 및 제어 패널 (실시간)")
    wc1, wc2, wc3, wc4 = st.columns(4)
    wc1.metric("물갈이 단계 (state)", w_state.get("state", "IDLE"))
    wc2.metric("운영 모드", str(w_state.get("mode", "approve")).upper())
    t_ok = w_state.get("tank_level_ok")
    wc3.metric("어항 수위 상태", "정상 🟢" if t_ok is True else ("낮음 🟡" if t_ok is False else "미수신"))
    wc4.metric("오늘 증발 보충량", f"{w_state.get('topup_24h_l', 0.0):.2f} L / 2.0 L")

    if w_state.get("pending_approval"):
        detail = w_state.get("pending_detail") or {}
        st.warning(f"⚠️ **물갈이 승인 대기 중**: {detail}")
        if st.button("✅ 물갈이 승인 (비료통 비움·새물통 채움 확인 후 클릭)", type="primary"):
            publish_mqtt("aqua/fish/water/request", {"req": "approve"})
            st.success("물갈이 승인 요청을 전송했습니다.")

    blocked_reasons = w_state.get("blocked")
    if blocked_reasons:
        b_text = ", ".join(blocked_reasons) if isinstance(blocked_reasons, list) else str(blocked_reasons)
        st.error(f"⛔ **물갈이 차단 사유 (blocked)**: {b_text}")

    b1, b2, b3, b4, b5 = st.columns(5)
    if b1.button("🔄 수동 물갈이 요청"):
        publish_mqtt("aqua/fish/water/request", {"req": "water_change"})
        st.info("수동 물갈이 요청 전송됨")
    if b2.button("🛑 긴급 정지 (STOP)"):
        publish_mqtt("aqua/fish/water/request", {"req": "stop"})
        st.warning("펌프 긴급 정지 요청 전송됨")
    if b3.button("🔓 중단(HALT) 해제"):
        publish_mqtt("aqua/fish/water/request", {"req": "halt_clear"})
        st.info("HALT 해제 요청 전송됨")
    if b4.button("🪣 비료통 비움 확인"):
        publish_mqtt("aqua/fish/water/request", {"req": "fert_empty"})
        st.success("비료통 비움(0L) 확인 전송됨")
    if b5.button("🔥 히터 차단 해제"):
        publish_mqtt("aqua/fish/water/request", {"req": "heater_reset"})
        st.info("히터 차단 해제 요청 전송됨")

    sub1, sub2, sub3, sub4 = st.columns(4)
    if sub1.button("🧪 pH 보정 시작"):
        publish_mqtt("aqua/fish/water/request", {"req": "ph_cal", "phase": "start"})
        st.info("pH 보정 시작 신호 전송")
    if sub2.button("🧪 pH 보정 끝"):
        publish_mqtt("aqua/fish/water/request", {"req": "ph_cal", "phase": "end"})
        st.info("pH 보정 종료 신호 전송")
    if sub3.button("📏 EC 측정 (30초)"):
        publish_mqtt("aqua/fish/water/request", {"req": "ec_measure"})
        st.info("EC 측정 명령 전송")
    with sub4:
        mode_idx = 0 if w_state.get("mode") == "approve" else 1
        new_mode = st.selectbox("물갈이 모드 변경", ["approve", "auto"], index=mode_idx, label_visibility="collapsed")
        if st.button("모드 적용"):
            publish_mqtt("aqua/fish/water/request", {"req": "mode", "value": new_mode})
            st.success(f"모드 변경 요청: {new_mode}")

    ec_val = w_state.get("ec") if w_state.get("ec") is not None else measures.get("ec")
    if isinstance(ec_val, dict):
        ec_val = ec_val.get("value")
    ec_str = f"{float(ec_val):.2f} mS/cm" if isinstance(ec_val, (int, float)) else "미측정"
    st.caption(f"ℹ️ EC 참고값(판단 미사용): {ec_str} | 안내: 어항 물을 컵에 뜸 → 프로브 담금 → 버튼 → 30초 → 증류수로 헹궈 말림")

    st.markdown("---")

    st.subheader("2. 시약 측정값 입력 (BIOMAX 키트 색상표 기준)")
    rc1, rc2, rc3 = st.columns(3)

    with rc1:
        nh3_in = st.number_input("암모니아 (mg/L NH3/NH4)", min_value=0.0, max_value=20.0, step=0.05, format="%.2f")
        nh3_conf = st.checkbox("재확인 (직전 값 4배 초과 시 체크)", key="conf_nh3")
        if st.button("암모니아 전송"):
            publish_mqtt("aqua/fish/water/manual", {"metric": "nh3_nh4", "value": nh3_in, "unit": "mg/L NH3/NH4", "confirm": nh3_conf})
            store["measures"]["nh3_nh4"] = nh3_in
            store["ts"]["nh3_nh4"] = time.time()
            record_sensor_log(store)
            st.success("암모니아 측정값 반영 및 전송 완료")

    with rc2:
        no2_in = st.number_input("아질산 (mg/L NO2)", min_value=0.0, max_value=10.0, step=0.05, format="%.2f")
        no2_conf = st.checkbox("재확인 (직전 값 4배 초과 시 체크)", key="conf_no2")
        if st.button("아질산 전송"):
            publish_mqtt("aqua/fish/water/manual", {"metric": "no2", "value": no2_in, "unit": "mg/L NO2", "confirm": no2_conf})
            store["measures"]["no2"] = no2_in
            store["ts"]["no2"] = time.time()
            record_sensor_log(store)
            st.success("아질산 측정값 반영 및 전송 완료")

    with rc3:
        no3_in = st.number_input("질산 (mg/L NO3)", min_value=0.0, max_value=200.0, step=1.0, format="%.2f")
        no3_conf = st.checkbox("재확인 (직전 값 4배 초과 시 체크)", key="conf_no3")
        if st.button("질산 전송"):
            publish_mqtt("aqua/fish/water/manual", {"metric": "no3", "value": no3_in, "unit": "mg/L NO3", "confirm": no3_conf})
            store["measures"]["no3"] = no3_in
            store["ts"]["no3"] = time.time()
            record_sensor_log(store)
            st.success("질산 측정값 반영 및 전송 완료")

    st.markdown("---")

    fish_names = get_effective_fish_names(store, fish_vision["ymd"])
    v_now_str = fish_vision["virtual_now"].strftime("%Y-%m-%d %H:%M:%S")
    st.subheader(f"3. 어류 개체 현황 ({'·'.join(fish_names)}) 및 질병 의심 검토 [24시간 지연: {v_now_str}]")

    if fish_vision["note_text"]:
        st.info(f"📋 **전달 폴더 특이사항 (`{fish_vision['ymd']}`)**: {fish_vision['note_text']}")

    if fish_vision["vision_state"] == "night":
        st.info("🌙 야간 조명이 꺼져 있어 영상 감지가 중지된 상태입니다. (연결 끊김 아님)")

    treated_list = w_state.get("treated", [])
    fish_rows = []
    for fn in fish_names:
        sess = fish_vision["fish_sessions"].get(fn, {})
        disp_name = f"{fn}?" if sess.get("name_sure") is False else fn
        raw_lbl = sess.get("label") or sess.get("status_code")
        if sess.get("insufficient"):
            lbl_text = "판정 불가 ⚪"
        elif sess.get("status_text"):
            icon_s = "🟡" if sess.get("suspect") else "🟢"
            lbl_text = f"{sess['status_text']} {icon_s}"
        else:
            lbl_text = DISEASE_LABELS.get(raw_lbl, "데이터 대기 ⚪")

        has_beh_alert = any(fn in k for k in fish_vision["behavior_alerts"].keys())
        is_suspect = sess.get("suspect", False)
        if beh_suppressed and has_beh_alert and not is_suspect:
            status_badge = "작업 중 🛠️"
        else:
            status_badge = "의심/이상 🟡" if (has_beh_alert or is_suspect) else "정상 🟢"
        if fn in treated_list:
            status_badge += " (치료 중 🏥)"

        fish_rows.append({
            "개체 이름": disp_name,
            "종합 상태": status_badge,
            "질병 의심 후보 (보조 정보)": lbl_text,
            "확정 상태": "확정됨" if sess.get("label_status") == "confirmed" else "잠정(24h 배치)",
            "최근 세션": sess.get("session", "-"),
            "최근 세션 시각": sess.get("ts", "-")
        })
    st.dataframe(pd.DataFrame(fish_rows), use_container_width=True)

    if fish_vision["disease_photos"]:
        st.write("**📸 질병 의심 포착 스냅샷 (24시간 지연 배치)**")
        p_cols = st.columns(min(3, len(fish_vision["disease_photos"])))
        for idx, dp in enumerate(fish_vision["disease_photos"]):
            with p_cols[idx % len(p_cols)]:
                cap = f"개체 {dp['name']} · {dp['session']} ({dp['label']})"
                if dp["img_path"] and os.path.isfile(dp["img_path"]):
                    st.image(dp["img_path"], caption=cap, width=260)
                elif dp["b64_data"]:
                    import base64
                    st.image(base64.b64decode(dp["b64_data"]), caption=cap, width=260)

    t_col1, t_col2 = st.columns(2)
    with t_col1:
        st.write("**🏥 치료 중 개체 설정 (수조 밖 격리/복귀)**")
        sel_fish_treat = st.selectbox("대상 개체 이름", fish_names, key="treat_fish_sel")
        tc1, tc2 = st.columns(2)
        if tc1.button("수조 밖(치료 시작)"):
            publish_mqtt("aqua/system/treatment_mode", {"name": sel_fish_treat, "active": True})
            st.warning(f"{sel_fish_treat} 개체 치료 중 모드 활성화 전송")
        if tc2.button("수조 복귀(치료 종료)"):
            publish_mqtt("aqua/system/treatment_mode", {"name": sel_fish_treat, "active": False})
            st.success(f"{sel_fish_treat} 개체 치료 종료 전송")

    with t_col2:
        st.write("**🩺 사람 질병 확인 기록 전송 (`review`)**")
        rev_fish = st.selectbox("확인할 개체", fish_names, key="rev_fish_sel")
        rev_label = st.selectbox("확인 결과", ["정상(이상없음)", "ich(백점병)", "septicemia(패혈증)", "dropsy(솔방울병)", "기타"])
        rev_note = st.text_input("비고 메모", placeholder="육안 확인 내용 입력")
        if st.button("확인 기록 Pi로 전송"):
            sess_id = fish_vision["fish_sessions"].get(rev_fish, {}).get("session", "manual")
            publish_mqtt("aqua/fish/disease/review", {
                "type": "review",
                "name": rev_fish,
                "session": sess_id,
                "label_confirmed": rev_label,
                "by": "operator",
                "note": rev_note
            })
            st.success(f"{rev_fish} 개체 확인 기록 전송 완료")

    st.markdown("---")

    st.subheader("4. 카메라 뷰어 (전면 `fish1` · 상단 `fish2`) 및 행동 지표 [24시간 지연]")
    cam_col1, cam_col2 = st.columns(2)
    with cam_col1:
        st.write("**📷 전면 카메라 (`fish1` 최신 ID 맵)**")
        if fish_vision["fish1_latest_img"]:
            st.image(
                fish_vision["fish1_latest_img"],
                caption=os.path.basename(fish_vision["fish1_latest_img"]),
                use_container_width=True
            )
        else:
            st.info("기준 시각 이전 전면 카메라 이미지가 없습니다.")

        if fish_vision["fish1_videos"]:
            sel_v1 = st.selectbox(
                "전면 카메라 녹화 영상 재생",
                fish_vision["fish1_videos"],
                format_func=os.path.basename,
                key="sel_vid_fish1"
            )
            st.video(sel_v1)

    with cam_col2:
        st.write("**📷 상단 카메라 (`fish2` 최신 ID 맵)**")
        if fish_vision["fish2_latest_img"]:
            st.image(
                fish_vision["fish2_latest_img"],
                caption=os.path.basename(fish_vision["fish2_latest_img"]),
                use_container_width=True
            )
        else:
            st.info("기준 시각 이전 상단 카메라 이미지가 없습니다.")

        if fish_vision["fish2_videos"]:
            sel_v2 = st.selectbox(
                "상단 카메라 녹화 영상 재생",
                fish_vision["fish2_videos"],
                format_func=os.path.basename,
                key="sel_vid_fish2"
            )
            st.video(sel_v2)

    if fish_vision["behavior_metrics"]:
        df_bm = pd.DataFrame(fish_vision["behavior_metrics"])
        df_speed = df_bm[df_bm["metric"] == "speed_bl_s"]
        if not df_speed.empty:
            st.write("**📊 수조 유영 속도 추이 (`speed_bl_s`, 24시간 지연 로그)**")
            piv = df_speed.pivot_table(index="time", columns="cam", values="value", aggfunc="mean")
            st.line_chart(piv, height=220)

    st.subheader("5. 급이 반응 및 행동 감지 현황")
    fe = fish_vision["feed_event"]
    if fe:
        fc1, fc2, fc3 = st.columns(3)
        fc1.metric("최근 급이 감지 시각", fe.get("feed_ts", "-"))
        fc2.metric("급이 반응 마릿수", f"{fe.get('n_responded', 0)} / {fe.get('n_fish', len(fish_names))} 마리")
        det_txt = "감지됨 🟢" if fe.get("detected") else f"미감지 ({fe.get('reason', '-')})"
        fc3.metric("급이 감지 여부", det_txt)
    else:
        st.caption("ℹ️ 기계식 타이머 급이(매일 11:00 전후) 후 카메라에서 감지된 반응 데이터가 표시됩니다.")

# PAGE 3: 식물 모니터링
elif selected_page == "식물 모니터링 (Plant)":
    st.header("🌱 식물 모니터링 및 관수 현황 (실시간)")
    st.markdown("---")

    st.subheader("1. 토양 환경 센서 (RS485)")
    sc1, sc2, sc3 = st.columns(3)
    sm = measures["soil_moisture"]
    stemp = measures["soil_temp"]
    sec = measures["soil_ec"]

    sc1.metric("토양 수분", f"{sm:.1f} %" if sm is not None else "수신 대기", last_seen_text("soil_moisture"))
    sc2.metric("토양 온도", f"{stemp:.1f} °C" if stemp is not None else "수신 대기", last_seen_text("soil_temp"))
    sc3.metric("토양 EC", f"{sec:.2f} mS/cm" if sec is not None else "수신 대기", last_seen_text("soil_ec"))

    st.subheader("2. 대기 및 광량 환경 센서 (SHT31 · BH1750)")
    ac1, ac2, ac3 = st.columns(3)
    at = measures["air_temp"]
    ah = measures["air_hum"]
    lx = measures["lux"]

    ac1.metric("대기 기온", f"{at:.1f} °C" if at is not None else "수신 대기", last_seen_text("air_temp"))
    ac2.metric("대기 습도", f"{ah:.1f} %" if ah is not None else "수신 대기", last_seen_text("air_hum"))
    ac3.metric("조도", f"{lx:.1f} lux" if lx is not None else "수신 대기", last_seen_text("lux"))

    st.markdown("---")

    st.subheader("3. 상추 물주기 (Irrigation) 상태")
    irr = w_state.get("irrigation") or {}
    if irr:
        ic1, ic2, ic3 = st.columns(3)
        ic1.metric("마지막 급수 시각", irr.get("last_ts", "기록 없음"))
        ic2.metric("사용량 (비료통 / 새물통)", f"{irr.get('fert_l', 0)}L / {irr.get('fresh_l', 0)}L")
        ic3.metric("상태 안내", irr.get("status", "정상"))
    else:
        st.info("ℹ️ 식물 담당자의 물주기 로직 또는 수질 엔진의 관수 상태(`irrigation`) 수신 대기 중입니다.")

    st.markdown("---")

    v_now_plant_str = virtual_fish_now.strftime("%Y-%m-%d %H:%M:%S")
    st.subheader(f"4. 식물 생육 비전 모니터링 [24시간 지연: {v_now_plant_str}]")

    plant_data_root_raw = st.text_input(
        "식물 비전 데이터 루트 폴더 경로",
        value=DEFAULT_PLANT_DATA_ROOT,
        key="plant_data_root_input",
        help="사이드바에서 선택한 날짜(YYYYMMDD) 폴더가 들어있는 상위 경로"
    )
    plant_data_root = plant_data_root_raw.strip().strip('"').strip("'")

    # 왼쪽 사이드바에서 선택한 날짜(virtual_fish_now)를 식물에도 동일하게 적용
    sel_plant_ymd = virtual_fish_now.strftime("%Y%m%d")
    if os.path.basename(os.path.normpath(plant_data_root)) == sel_plant_ymd:
        plant_data_dir = plant_data_root
    elif os.path.isdir(os.path.join(plant_data_root, sel_plant_ymd)):
        plant_data_dir = os.path.join(plant_data_root, sel_plant_ymd)
    else:
        plant_data_dir = plant_data_root

    det_csv_path = os.path.join(plant_data_dir, "detections.csv")
    base_json_path = os.path.join(plant_data_dir, "plant_baseline.json")
    boxed_dir = os.path.join(plant_data_dir, "boxed")
    raw_dir = os.path.join(plant_data_dir, "raw")
    note_txt_path = os.path.join(plant_data_dir, "특이사항.txt")

    if os.path.isfile(note_txt_path):
        try:
            with open(note_txt_path, "r", encoding="utf-8") as f:
                st.info(f"📋 **식물 Pi 특이사항 (`{sel_plant_ymd}`)**: {f.read().strip()}")
        except Exception:
            try:
                with open(note_txt_path, "r", encoding="cp949") as f:
                    st.info(f"📋 **식물 Pi 특이사항 (`{sel_plant_ymd}`)**: {f.read().strip()}")
            except Exception:
                pass

    if os.path.isfile(det_csv_path):
        try:
            df_det = pd.read_csv(det_csv_path)
            df_det.columns = [c.strip() for c in df_det.columns]
            time_col = "time" if "time" in df_det.columns else ("ts" if "ts" in df_det.columns else None)
            status_col = "class" if "class" in df_det.columns else ("status" if "status" in df_det.columns else None)

            if not df_det.empty and time_col:
                ts_list = sorted(df_det[time_col].astype(str).unique().tolist())
                cutoff_str = virtual_fish_now.strftime("%Y-%m-%d %H:%M:%S")
                valid_ts = [t for t in ts_list if t.replace("T", " ")[:19] <= cutoff_str]
                sel_ts = valid_ts[-1] if valid_ts else ts_list[0]

                st.caption(f"⏱️ 기준 시각(`{cutoff_str}`) 반영 촬영 스냅샷: **`{sel_ts}`**")
                df_snap = df_det[df_det[time_col].astype(str) == sel_ts].copy()

                p_cols = st.columns(max(1, len(df_snap)))
                for idx, (_, row) in enumerate(df_snap.iterrows()):
                    with p_cols[idx % len(p_cols)]:
                        pid = int(row["plant_id"]) if pd.notna(row.get("plant_id")) else (idx + 1)
                        status_raw = str(row.get(status_col, "unknown")).strip().lower() if status_col else "unknown"
                        badge = "정상 🟢" if status_raw == "normal" else ("이상 🟡" if status_raw == "abnormal" else "보류 ⚪")
                        g_pct = float(row.get("green_ratio", 0.0)) * 100
                        d_pct = float(row.get("drop", 0.0)) * 100
                        st.metric(
                            f"{pid}번 화분 ({badge})",
                            f"초록 면적 {g_pct:.1f}%",
                            f"기준 대비 감소율: {d_pct:+.2f}%"
                        )

                img_name = str(df_snap.iloc[0].get("image", "")).strip()
                stem = os.path.splitext(img_name)[0]  # 확장자 제거한 이름 (예: 1205_120035)

                boxed_matches = glob.glob(os.path.join(boxed_dir, f"*{stem}*")) if stem else []
                raw_matches = glob.glob(os.path.join(raw_dir, f"*{stem}*")) if stem else []

                boxed_img_path = boxed_matches[0] if boxed_matches else ""
                raw_img_path = raw_matches[0] if raw_matches else ""

                img_col1, img_col2 = st.columns(2)

                with img_col1:
                    if img_name and os.path.isfile(boxed_img_path):
                        st.image(boxed_img_path, caption=f"바운딩 박스 결과 ({img_name} · {sel_ts})", use_container_width=True)
                    else:
                        st.caption("바운딩 박스 이미지(`boxed/`)가 없습니다.")
                with img_col2:
                    if img_name and os.path.isfile(raw_img_path):
                        st.image(raw_img_path, caption=f"원본 촬영 이미지 ({img_name} · {sel_ts})", use_container_width=True)

                if os.path.isfile(base_json_path):
                    with open(base_json_path, "r", encoding="utf-8") as f:
                        b_info = json.load(f)
                    st.caption(
                        f"📌 기준선 설정 시각: `{b_info.get('created_at', '-')}` | "
                        f"이상 판정 임계 감소율: `{float(b_info.get('threshold', 0.04)) * 100:.1f}%`"
                    )

                with st.expander(f"📋 `{sel_plant_ymd}` 전체 식물 비전 판정 이력 (`detections.csv`) 보기"):
                    st.dataframe(df_det, use_container_width=True)
            else:
                st.warning("`detections.csv` 파일이 비어 있거나 시간(`time`/`ts`) 컬럼이 없습니다.")
        except Exception as e:
            st.error(f"식물 비전 데이터 로드 중 오류: {e}")
    else:
        st.info(f"ℹ️ `{plant_data_dir}` 폴더에 식물 Pi 데이터(`detections.csv`, `boxed/`)를 넣으면 1·2·3번 화분 생육 상태와 이미지가 표시됩니다.")

# PAGE 4: 시스템 관리
elif selected_page == "시스템 관리 (Admin)":
    st.header("⚙️ 시스템 관리 (Admin)")
    st.markdown("---")

    st.subheader("1. 센서 데이터 로그 (CSV 저장 및 다운로드)")
    if os.path.isfile(CSV_LOG_FILE):
        df_csv = pd.read_csv(CSV_LOG_FILE, on_bad_lines="skip")
        st.write(f"총 **{len(df_csv)}건**의 실시간 센서 데이터가 `{CSV_LOG_FILE}`에 저장되어 있습니다.")
        with open(CSV_LOG_FILE, "rb") as f:
            st.download_button(
                label="📥 전체 센서 기록 CSV 다운로드",
                data=f,
                file_name=f"aquaponics_log_{datetime.date.today()}.csv",
                mime="text/csv"
            )
        st.dataframe(df_csv.tail(15), use_container_width=True)
    else:
        st.info("아직 저장된 CSV 로그 파일이 없습니다. 센서가 연결되면 자동으로 기록이 시작됩니다.")

    st.markdown("---")

    st.subheader("2. 현재 활성 경보 원시 데이터")
    if active_alerts_list:
        st.json(active_alerts_list)
    else:
        st.write("활성 경보 없음")

    st.subheader("3. 수질 엔진 상태 스냅샷 (`aqua/fish/water/state`)")
    st.json(w_state)

    st.markdown("---")

    st.subheader("4. 펌프 수동 테스트 제어 (`esp_plant`)")
    st.caption("물 호스 미연결 시 공회전 방지를 위해 1회 클릭당 2초만 작동 후 자동 정지됩니다.")

    def send_plant_pump_cmd(payload_dict):
        broker = st.session_state.get("mqtt_broker", "broker.emqx.io")
        publish.single(
            topic="aqua/plant/actuator/cmd",
            payload=json.dumps(payload_dict),
            hostname=broker,
            port=1883
        )

    col_p2, col_p4, col_stop = st.columns(3)

    with col_p2:
        if st.button("💧 P2 2초 작동 (비료통→화분)", use_container_width=True):
            cmd = {
                "cmd": "pump",
                "pump": "P2",
                "action": "on",
                "duration_s": 60.0,
                "max_s": 60.0,
                "req_id": f"ui_p2_{int(time.time())}"
            }
            send_plant_pump_cmd(cmd)
            st.toast("P2 펌프 2초 작동 명령 전송 완료!")

    with col_p4:
        if st.button("🚿 P4 2초 작동 (새물통→화분)", use_container_width=True):
            cmd = {
                "cmd": "pump",
                "pump": "P4",
                "action": "on",
                "duration_s": 60.0,
                "max_s": 60.0,
                "req_id": f"ui_p4_{int(time.time())}"
            }
            send_plant_pump_cmd(cmd)
            st.toast("P4 펌프 2초 작동 명령 전송 완료!")

    with col_stop:
        if st.button("🛑 전체 펌프 즉시 정지", type="primary", use_container_width=True):
            send_plant_pump_cmd({"cmd": "pumps_off"})
            st.toast("긴급 정지(pumps_off) 명령 전송!")

    st.markdown("#### 🐟 어류 파트 펌프 수동 테스트 (`esp_fish`)")
    col_p1, col_p3, col_fish_stop = st.columns(3)

    with col_p1:
        if st.button("P1 펌프 테스트 (어항→분변통, 2초)", use_container_width=True):
            broker = st.session_state.get("mqtt_broker", "broker.emqx.io")
            payload = {
                "cmd": "pump",
                "pump": "P1",
                "action": "on",
                "duration_s": 60.0,
                "max_s": 60.0,
                "req_id": f"manual_p1_{int(time.time())}",
            }
            publish.single("aqua/fish/actuator/cmd", json.dumps(payload), hostname=broker, port=1883)
            st.info("P1(어항→분변통) 2초 작동 명령 전송 완료 (어항 저수위/분변통 만수위 시 자동 차단)")

    with col_p3:
        if st.button("P3 펌프 테스트 (새물통→어항, 2초)", use_container_width=True):
            broker = st.session_state.get("mqtt_broker", "broker.emqx.io")
            payload = {
                "cmd": "pump",
                "pump": "P3",
                "action": "on",
                "duration_s": 60.0,
                "max_s": 60.0,
                "req_id": f"manual_p3_{int(time.time())}",
            }
            publish.single("aqua/fish/actuator/cmd", json.dumps(payload), hostname=broker, port=1883)
            st.info("P3(새물통→어항) 2초 작동 명령 전송 완료")

    with col_fish_stop:
        if st.button("🛑 어류 펌프 전체 긴급 정지", use_container_width=True):
            broker = st.session_state.get("mqtt_broker", "broker.emqx.io")
            publish.single("aqua/fish/actuator/cmd", json.dumps({"cmd": "pumps_off"}), hostname=broker, port=1883)
            st.warning("어류 파트 펌프(P1, P3) 즉시 정지 명령 전송 완료")

# -------------------------------------------------------------------
# 6. 자동 새로고침 (10초 주기)
# -------------------------------------------------------------------
if auto_refresh:
    time.sleep(10)
    st.rerun()
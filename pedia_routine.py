"""
pedia_routine.py — 📚 JM 백과사전 프로그램 1번째 기능: 루틴 알람 (2026-11-30 JM)
──────────────────────────────────────────────────────
가이드북 '하루 루틴' 표를 월~금(2026-12-21 변경, 원래 화·목·토) @jm_pedia_bot(JM 루틴)으로 보냄.
그냥 알림이 아니라, 볼 곳으로 바로 가는 링크 버튼을 같이 붙임.

· 토요일은 JM 자유시간이라 보내지 않음, 일요일도 안 보냄 (2026-12-21 JM)
· 주식 쪽 send_telegram과 별개 봇으로 보냄
· 보낸 기록은 telegram_sent_log에 'pedia:시각'으로 남겨서 서버가 재시작돼도 두 번 안 감
· 환경변수: PEDIA_BOT_TOKEN · PEDIA_CHAT_ID

확인용 주소
  /api/pedia-routine              오늘 보낼 목록 + 보냈는지
  /api/pedia-test?send=true       '✅ 연결 성공' 테스트 메시지
  /api/pedia-preview?hm=0800&send=true   그 시각 알람을 지금 미리 받아보기 (기록은 안 남김)
"""
import os
import time
import threading

import requests

PEDIA_BOT_TOKEN = os.environ.get("PEDIA_BOT_TOKEN", "")
PEDIA_CHAT_ID = os.environ.get("PEDIA_CHAT_ID", "")

ROUTINE_DAYS = {0: "월", 1: "화", 2: "수", 3: "목", 4: "금"}  # weekday(): 월=0 … 일=6 · 2026-12-21 JM: 평일 매일, 토요일은 자유시간이라 끔
SEND_WINDOW_MIN = 10  # 정각을 놓쳐도(서버 재시작 등) 10분 안이면 보냄

# 🔗 채널 홈 화면 (JM이 준 주소 · 2026-11-30)
YT = {
    "뷰티풀너드": "https://www.youtube.com/@%EB%B7%B0%ED%8B%B0%ED%92%80%EB%84%88%EB%93%9C",
    "홍춘욱": "https://www.youtube.com/@chunukhong",
    "손경제": "https://www.youtube.com/@%EC%86%90%EA%B2%BD%EC%A0%9C",
    "그알": "https://www.youtube.com/@sbstruth",
    "슈카": "https://www.youtube.com/@syukaworld",
    "북클럽": "https://www.youtube.com/@1percentBookClub",
}
CHRONICLE_SONG = "https://claude.ai/artifact/HoFXkDQrN1VVkPe5wy94TP#song"

# (시, 분, 알람 글, [(버튼 글, 주소)])  — 버튼이 없으면 알림만
ROUTINE_TTS = [
    (5, 55, "🚗 출근 · 뷰티풀너드 ak캐스트", [("▶ 뷰티풀너드 바로 보기", YT["뷰티풀너드"])]),
    (7, 0, "🌍 세계뉴스 · 뷰티풀너드 ak캐스트", [("▶ 뷰티풀너드 바로 보기", YT["뷰티풀너드"])]),
    (8, 0, "📺 홍춘욱의 경제강의노트", [("▶ 홍춘욱 채널 바로 보기", YT["홍춘욱"])]),
    (9, 0, "📻 손에 잡히는 경제+", [("▶ 손경제 채널 바로 보기", YT["손경제"])]),
    (10, 0, "🌅 오전 테마장세 · 그것이 알고싶다", [("▶ 그알 채널 바로 보기", YT["그알"])]),
    (11, 0, "📢 오전 공시 · 슈카월드", [("▶ 슈카월드 바로 보기", YT["슈카"])]),
    (12, 15, "🌐 각국 뉴스 · 🎬 OTT", []),
    (12, 55, "☀️ 기상 · 📖 이혜성의 1% 북클럽", [("▶ 1% 북클럽 바로 보기", YT["북클럽"])]),
    (14, 0, "🗓 주요 일정 · 어쩌다 어른\n🔔 티빙에서 보기", []),
    (15, 0, "😄 유퀴즈\n🔔 티빙에서 보기", []),
    (16, 0, "💰 오늘의 수급 · 벌거벗은 한국사·세계사\n🔔 티빙에서 보기", []),
    (17, 0, "🚗 퇴근 · 📢 오후 공시 · 🎵 연도별 인기곡", [("▶ 연대기 노래 탭 열기", CHRONICLE_SONG)]),
    (21, 0, "📝 오늘의 리포트 · 🧊 3D모델링, 🎮 게임", []),
]

_state = {"started": "", "ticks": 0, "last": "", "sent": [], "err": ""}


def _hm(h, m):
    return f"{h:02d}{m:02d}"


def _text(day_label, date_str, h, m, body):
    return f"📚 JM 루틴 · {date_str}({day_label}) {h:02d}:{m:02d}\n{body}"


def _send(text, buttons=None):
    """루틴봇 전송 — 주말 OFF 규칙 없음. 성공하면 (True, ''), 실패하면 (False, 이유)"""
    if not PEDIA_BOT_TOKEN or not PEDIA_CHAT_ID:
        return False, "PEDIA_BOT_TOKEN / PEDIA_CHAT_ID 환경변수가 비어 있어요"
    payload = {"chat_id": PEDIA_CHAT_ID, "text": text, "disable_web_page_preview": True}
    if buttons:
        payload["reply_markup"] = {"inline_keyboard": [[{"text": t, "url": u}] for t, u in buttons]}
    try:
        res = requests.post(f"https://api.telegram.org/bot{PEDIA_BOT_TOKEN}/sendMessage", json=payload, timeout=10)
        if res.ok:
            return True, ""
        why = {401: "토큰이 틀렸어요 (Render PEDIA_BOT_TOKEN 확인)",
               403: "@jm_pedia_bot 대화방에서 /start를 눌러 주세요",
               400: "대화방을 못 찾았어요 (PEDIA_CHAT_ID 확인)"}.get(res.status_code, "")
        return False, f"{res.status_code} · {why} · {res.text[:150]}"
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


def setup(app, supabase, now_kst):
    """main.py 맨 끝에서 한 번 부름: 확인용 주소 등록 + 서버 켜질 때 루틴 시계 시작"""

    def _claim(kind, day):
        # 먼저 기록을 박고(insert) 성공한 쪽만 보냄 → 두 번 안 감
        try:
            got = supabase.table("telegram_sent_log").select("kind").eq("kind", kind).eq("ref_date", day).limit(1).execute()
            if got.data:
                return False
        except Exception:
            return False
        try:
            supabase.table("telegram_sent_log").insert({"kind": kind, "ref_date": day}).execute()
            return True
        except Exception:
            return False

    def _unclaim(kind, day):
        try:
            supabase.table("telegram_sent_log").delete().eq("kind", kind).eq("ref_date", day).execute()
        except Exception:
            pass

    def _sent_kinds(day):
        try:
            rows = (supabase.table("telegram_sent_log").select("kind").eq("ref_date", day)
                    .like("kind", "pedia:%").limit(100).execute().data or [])
            return {r.get("kind") for r in rows}
        except Exception:
            return set()

    def _tick():
        now = now_kst()
        wd = now.weekday()
        if wd not in ROUTINE_DAYS:
            return
        day = now.strftime("%Y-%m-%d")
        date_str = now.strftime("%m/%d").lstrip("0").replace("/0", "/")
        for h, m, body, buttons in ROUTINE_TTS:
            due = now.replace(hour=h, minute=m, second=0, microsecond=0)
            late = (now - due).total_seconds()
            if late < 0 or late > SEND_WINDOW_MIN * 60:
                continue
            kind = f"pedia:{_hm(h, m)}"
            if not _claim(kind, day):
                continue
            ok, why = _send(_text(ROUTINE_DAYS[wd], date_str, h, m, body), buttons)
            if ok:
                _state["sent"].append(f"{day} {h:02d}:{m:02d}")
                _state["sent"] = _state["sent"][-30:]
            else:
                _state["err"] = f"{now.strftime('%H:%M:%S')} {h:02d}:{m:02d} 실패 — {why}"
                print(f"[pedia_routine] {h:02d}:{m:02d} 전송 실패: {why}")
                _unclaim(kind, day)  # 다음 바퀴에 다시 시도

    def _loop():
        time.sleep(25)
        _state["started"] = now_kst().strftime("%m-%d %H:%M:%S")
        while True:
            _state["ticks"] += 1
            _state["last"] = now_kst().strftime("%H:%M:%S")
            try:
                _tick()
            except Exception as e:
                _state["err"] = f"{type(e).__name__}: {e}"[:300]
                print(f"[pedia_routine] 시계 오류: {e}")
            time.sleep(20)

    @app.on_event("startup")
    async def _start_pedia_routine():
        # 서버 이전용 '일하지 마' 스위치(JOBS_ENABLED=0)는 그대로 따름
        if os.environ.get("JOBS_ENABLED", "1") == "0":
            print("[pedia_routine] JOBS_ENABLED=0 → 루틴 알람 꺼짐")
            return
        threading.Thread(target=_loop, daemon=True).start()
        print("[pedia_routine] 📚 루틴 알람 시계 시작 (월~금)")

    @app.get("/api/pedia-routine")
    def pedia_routine_status():
        now = now_kst()
        day = now.strftime("%Y-%m-%d")
        sent = _sent_kinds(day)
        today_on = now.weekday() in ROUTINE_DAYS
        items = [{"time": f"{h:02d}:{m:02d}", "text": body.replace("\n", " / "),
                  "links": len(buttons), "sent": f"pedia:{_hm(h, m)}" in sent}
                 for h, m, body, buttons in ROUTINE_TTS]
        return {"ok": True, "now": now.strftime("%Y-%m-%d %H:%M:%S"),
                "today": "보내는 날 (" + ROUTINE_DAYS[now.weekday()] + ")" if today_on else "쉬는 날 (월~금만)",
                "token_set": bool(PEDIA_BOT_TOKEN), "chat_set": bool(PEDIA_CHAT_ID),
                "clock": _state, "items": items}

    @app.get("/api/pedia-test")
    def pedia_test(send: bool = False):
        if not send:
            return {"ok": True, "token_set": bool(PEDIA_BOT_TOKEN), "chat_set": bool(PEDIA_CHAT_ID),
                    "hint": "?send=true 를 붙이면 테스트 메시지를 보냄"}
        ok, why = _send("✅ 연결 성공 — 📚 JM 루틴 알람이 서버에서 보낸 메시지예요")
        return {"ok": ok, "error": why}

    @app.get("/api/pedia-preview")
    def pedia_preview(hm: str = "0800", send: bool = False):
        for h, m, body, buttons in ROUTINE_TTS:
            if _hm(h, m) == hm.replace(":", ""):
                now = now_kst()
                label = ROUTINE_DAYS.get(now.weekday(), "미리보기")
                text = _text(label, now.strftime("%m/%d").lstrip("0").replace("/0", "/"), h, m, body)
                if not send:
                    return {"ok": True, "text": text, "buttons": buttons}
                ok, why = _send(text, buttons)
                return {"ok": ok, "error": why, "text": text}
        return {"ok": False, "error": "그런 시각이 없어요", "times": [_hm(h, m) for h, m, _, _ in ROUTINE_TTS]}

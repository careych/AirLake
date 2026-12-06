"""Vietnamese bot texts and inline keyboards. No internal terms, no safety promises."""

import os
from datetime import timedelta

from ingestion.openaq import utc

SITE = f"https://public.{os.environ.get('AIRLAKE_SITE_APP', 'dhyvgpdsnj4zi')}.amplifyapp.com/"
VIETNAM = timedelta(hours=7)
STATIONS = {
    6123215: "Gia Lâm · Ocean Park",
    99385: "Tây Hồ · cảm biến cộng đồng (vị trí gần đúng)",
}
THRESHOLDS = (25, 35, 50, 75, 100)


def vn_time(value):
    t = utc(value) + VIETNAM
    return t.strftime("%H:%M %d/%m")


def measured(station_id, observed_at):
    """Dragon reports hourly means stamped at the END of the hour."""
    if station_id == 6123215:
        start = utc(observed_at) - timedelta(hours=1) + VIETNAM
        return f"trung bình {start:%H:%M}–{vn_time(observed_at)}"
    return f"đo lúc {vn_time(observed_at)}"


FRESHNESS_NOTE = {
    "recent": "",  # projections written before 2026-11-16
    "fresh": "",
    "delayed": " (điểm đo cập nhật chậm)",
}


def age(value, now):
    minutes = int((utc(now) - utc(value)).total_seconds() // 60)
    return (
        f"{minutes} phút trước"
        if minutes < 60
        else f"{minutes // 60} giờ {minutes % 60} phút trước"
    )


def number(v):
    return f"{v:.1f}".replace(".", ",")


def keyboard(rows):
    return {
        "inline_keyboard": [
            [{"text": t, "callback_data": d} for t, d in row] for row in rows
        ]
    }


MAIN_MENU = keyboard(
    [
        [("🔔 Đăng ký cảnh báo", "sub"), ("📍 Số đo mới nhất", "latest")],
        [("🕘 Giờ thường ít bụi hơn", "hours"), ("⚙️ Cảnh báo của tôi", "status")],
    ]
)


def welcome():
    return (
        "Chào bạn! Đây là bot AirLake, theo dõi bụi mịn PM2.5 ở Hà Nội.\n\n"
        "Bạn có thể:\n"
        "• xem số đo mới nhất ở Gia Lâm và Tây Hồ,\n"
        "• nhận tin nhắn khi bụi mịn tại trạm bạn chọn vượt ngưỡng bạn đặt.\n\n"
        "AirLake mới có 2 điểm đo, chưa phủ cả thành phố. Chọn một mục bên dưới để bắt đầu."
    )


HELP = (
    "Các lệnh:\n"
    "/latest – số đo mới nhất\n"
    "/subscribe – đăng ký cảnh báo\n"
    "/status – xem cảnh báo bạn đã đăng ký\n"
    "/settings – đổi trạm, ngưỡng hoặc tạm dừng\n"
    "/hours – giờ thường ít bụi hơn (theo dữ liệu đã có)\n"
    "/unsubscribe – hủy cảnh báo\n\n"
    "Bot chỉ nhắn khi số đo thật vượt ngưỡng; không dùng dự báo để cảnh báo."
)


def choose_station():
    return "Bạn muốn theo dõi trạm nào?", keyboard(
        [[(name, f"st:{sid}")] for sid, name in STATIONS.items()]
    )


def choose_threshold(station_id):
    return (
        (
            f"Trạm: {STATIONS[station_id]}\n\nNhắn cho bạn khi PM2.5 đạt từ bao nhiêu µg/m³?\n"
            "Để tham khảo: WHO khuyến nghị trung bình 24 giờ không quá 15 µg/m³."
        ),
        keyboard(
            [
                [(f"{t}", f"th:{station_id}:{t}") for t in THRESHOLDS],
                [("Nhập số khác", f"custom:{station_id}")],
            ]
        ),
    )


def confirm(station_id, threshold):
    return (
        (
            f"Xác nhận đăng ký:\nTrạm: {STATIONS[station_id]}\nNgưỡng: {threshold} µg/m³\n\n"
            "Bot sẽ nhắn một lần khi bụi vượt ngưỡng và chỉ nhắn lại sau khi mức bụi đã giảm xuống."
        ),
        keyboard(
            [[("✅ Xác nhận", f"ok:{station_id}:{threshold}"), ("Hủy", "cancel")]]
        ),
    )


def subscribed(station_id, threshold):
    return f"Đã bật cảnh báo cho {STATIONS[station_id]} ở ngưỡng {threshold} µg/m³. Xem lại bất cứ lúc nào bằng /status."


def reading_line(o, now):
    if o.get("observed_at") is None or o.get("pm25") is None:
        return f"• {STATIONS[o['station_id']]}: chưa có số đo."
    old = FRESHNESS_NOTE.get(o.get("freshness", {}).get("status"), " (số đo đã cũ)")
    return f"• {STATIONS[o['station_id']]}: {number(o['pm25'])} µg/m³, {measured(o['station_id'], o['observed_at'])} ({age(o['observed_at'], now)}){old}"


def latest(projection, now):
    lines = ["Số đo mới nhất (PM2.5):"]
    lines += [reading_line(o, now) for o in projection["observations"]]
    m = projection["model"]["current"]
    lines += [
        "",
        f"Mô hình CAMS ước tính cho cả vùng trung tâm (~45 km): {number(m['pm25'])} µg/m³ lúc {vn_time(m['valid_at'])}. Đây là ước tính, không phải số đo.",
        "",
        f"Chi tiết: {SITE}",
    ]
    return "\n".join(lines)


def status(sub, projection, now):
    if not sub:
        return "Bạn chưa đăng ký cảnh báo. Gõ /subscribe để bắt đầu.", None
    obs = next(
        (o for o in projection["observations"] if o["station_id"] == sub["station_id"]),
        None,
    )
    state = "đang bật" if sub["active"] else "đang tạm dừng"
    last = sub.get("state", {}).get("last_alert_at")
    text = (
        f"Cảnh báo của bạn ({state}):\nTrạm: {STATIONS[sub['station_id']]}\nNgưỡng: {sub['threshold']} µg/m³\n"
        f"Tin cảnh báo gần nhất: {vn_time(last) if last else 'chưa có'}\n\n"
        + (reading_line(obs, now) if obs else "")
    )
    return text, settings_menu(sub)


def settings_menu(sub):
    toggle = ("⏸ Tạm dừng", "pause") if sub["active"] else ("▶️ Bật lại", "resume")
    return keyboard(
        [
            [("Đổi trạm", "sub"), ("Đổi ngưỡng", f"st:{sub['station_id']}")],
            [toggle, ("Hủy cảnh báo", "unsub")],
        ]
    )


def unsubscribe_confirm():
    return "Bạn chắc chắn muốn hủy cảnh báo? Thông tin đăng ký sẽ bị xóa.", keyboard(
        [[("Hủy cảnh báo", "unsub_ok"), ("Giữ lại", "cancel")]]
    )


def alert(station_id, value, threshold, observed_at, now):
    return (
        "⚠️ Bụi mịn tại trạm bạn theo dõi đang cao\n\n"
        f"Trạm: {STATIONS[station_id]}\n"
        f"PM2.5: {number(value)} µg/m³\n"
        f"Ngưỡng bạn chọn: {threshold} µg/m³\n"
        f"Thời gian: {measured(station_id, observed_at)} ({age(observed_at, now)})\n\n"
        "Số đo thật tại trạm đã đạt ngưỡng bạn đăng ký. Bạn có thể cân nhắc giảm hoạt động gắng sức ngoài trời.\n\n"
        f"Xem chi tiết: {SITE}\n"
        "Đổi cài đặt: /settings · Tắt cảnh báo: /unsubscribe"
    )


def hours(pattern):
    rows = sorted(
        (h for h in pattern["hours"] if h["pm25"] is not None), key=lambda h: h["pm25"]
    )
    fmt = lambda h: f"{h['hour']:02d}:00 (~{number(h['pm25'])} µg/m³)"
    return (
        f"Theo số đo tại {STATIONS[pattern['station_id']]} trong {pattern['period']}:\n"
        f"• Thường ít bụi hơn: {', '.join(fmt(h) for h in rows[:3])}\n"
        f"• Thường nhiều bụi hơn: {', '.join(fmt(h) for h in rows[-3:])}\n\n"
        "Đây là trung bình của dữ liệu đã có ở một trạm, không phải dự báo cho hôm nay. Dự báo xem tại: "
        + SITE
    )

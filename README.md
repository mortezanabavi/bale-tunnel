# Bale Tunnel

A SOCKS5 proxy that carries TCP traffic through [Bale](https://bale.ai) messenger bots.

<div dir="rtl">

پروکسی SOCKS5 که ترافیک TCP را از طریق ربات‌های (بازوهای) پیام‌رسان بله عبور می‌دهد.

</div>

```
Browser / App ──SOCKS5──> client (your PC) ──> Bale Bot API <── server (VPS) ──> Internet
```

<div dir="rtl">

## چطور کار می‌کند

- فهرست دستورهای هر ربات (`setMyCommands`) مثل یک صندوق پستی عمل می‌کند. بسته‌های کوچک داخل آن نوشته می‌شوند.
- بسته‌های بزرگ به‌صورت فایل ارسال می‌شوند (`sendDocument`) و شناسه فایل در صندوق قرار می‌گیرد.
- هر ربات همزمان یک بسته در راه دارد. با ۴ ربات در هر جهت، ۴ بسته موازی ارسال می‌شود.
- بسته‌ها شماره‌گذاری می‌شوند، به ترتیب تحویل داده می‌شوند و تا دریافت رسید در صندوق می‌مانند.

## پیش‌نیازها

| مورد | توضیح |
|---|---|
| سیستم کاربر | ویندوز، لینوکس یا مک با Python 3.8 به بالا |
| سرور | VPS لینوکسی با Python 3.8 به بالا که هم به `tapi.bale.ai` و هم به اینترنت مقصد دسترسی دارد |
| کتابخانه | `aiohttp` (در `requirements.txt`) |
| حساب بله | برای ساخت ربات‌ها |
| ربات‌ها | حداقل ۲ تا (هر جهت یکی). پیشنهاد: ۸ تا (هر جهت ۴ تا) |
| گروه بله | ساخت یک گروه در بله و اضافه و ادمین کردن ربات و ذخیره کردن chat_id گروه |

## مرحله ۱: ساخت ربات‌ها

۱. در بله به `@botfather` پیام بدهید و ۸ ربات بسازید. توکن هر کدام را نگه دارید.

۲. وارد هر ۸ ربات شوید و دکمه **شروع (Start)** را بزنید. بدون این کار ربات نمی‌تواند فایل ارسال کند.

۳. یک گروه بله بسازید، ربات ها را در ان اضافه و ادمین کنید.

۴. شناسه گروه (`chat_id`) خود را پیدا کنید. بعد از زدن Start، این آدرس را با توکن یکی از ربات‌ها باز کنید و مقدار `message.chat.id` را بردارید:

</div>

```
https://tapi.bale.ai/bot<TOKEN>/getUpdates
```

<div dir="rtl">

> ربات‌ها را فقط برای همین تونل استفاده کنید، چون برنامه فهرست دستورهای آن‌ها را بازنویسی می‌کند.

## مرحله ۲: تنظیمات

فایل `config.example.json` را با نام `config.json` کپی کنید و `chat_id` و توکن‌ها را در آن بنویسید. **همین فایل** باید هم روی سیستم شما و هم روی سرور باشد.

- `client_to_server_tokens`: ربات‌های مسیر ارسال (آپلود)
- `server_to_client_tokens`: ربات‌های مسیر دریافت (دانلود)

## مرحله ۳: نصب سرور (لینوکس با systemd)

فایل‌ها را از سیستم خودتان به سرور بفرستید (`SERVER_IP` را عوض کنید):

</div>

```bash
ssh root@SERVER_IP "mkdir -p /opt/bale-tunnel"
scp bale_tunnel.py bale_vpn_server.py requirements.txt bale-vpn.service config.json root@SERVER_IP:/opt/bale-tunnel/
```

<div dir="rtl">

سپس روی سرور:

</div>

```bash
cd /opt/bale-tunnel
apt update && apt install -y python3-venv
python3 -m venv venv
venv/bin/pip install -r requirements.txt
useradd --system --no-create-home --shell /usr/sbin/nologin baletunnel
chown root:baletunnel config.json && chmod 640 config.json
cp bale-vpn.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now bale-vpn
journalctl -u bale-vpn -f
```

<div dir="rtl">

اگر همه چیز درست باشد، این پیام را می‌بینید: `Bale VPN Tunnel Server started`

## مرحله ۴: اجرای کلاینت

ویندوز (PowerShell):

</div>

```powershell
py -m venv venv
.\venv\Scripts\pip install -r requirements.txt
.\venv\Scripts\python bale_vpn_client.py
```

<div dir="rtl">

لینوکس و مک:

</div>

```bash
python3 -m venv venv
venv/bin/pip install -r requirements.txt
venv/bin/python bale_vpn_client.py
```

<div dir="rtl">

پروکسی روی `127.0.0.1:10808` باز می‌شود. برای تغییر پورت، متغیر محیطی `BALE_PORT` را تنظیم کنید.

## مرحله ۵: استفاده

در برنامه یا مرورگر، پروکسی را روی **SOCKS5**، آدرس `127.0.0.1` و پورت `10808` تنظیم کنید و «ارسال DNS از پروکسی» را روشن کنید.

- **Firefox:** ‏Settings ← Network Settings ← Manual proxy ← SOCKS v5 و گزینه «Proxy DNS when using SOCKS v5»
- **Telegram:** ‏Settings ← Advanced ← Connection type ← SOCKS5

تست:

</div>

```
curl -x socks5h://127.0.0.1:10808 https://api.ipify.org
```

<div dir="rtl">

خروجی باید IP سرور شما باشد.

## عملکرد و محدودیت‌ها

- در تست با ۸ ربات، دانلود حدود ۷۵۰ تا ۱۰۰۰ و آپلود حدود ۹۰ تا ۱۴۵ کیلوبایت بر ثانیه بود. سرعت به اینترنت شما و وضعیت بله بستگی دارد.
- تأخیر بالاست (معمولاً ۱ تا ۵ ثانیه برای باز شدن صفحه). برای بازی و تماس مناسب نیست.
- فقط TCP (دستور `CONNECT`) پشتیبانی می‌شود و UDP ندارد.
- اتصال بلافاصله تأیید می‌شود. اگر مقصد در دسترس نباشد، اتصال بدون پیام خطای SOCKS بسته می‌شود.
- با هر مجموعه ربات فقط **یک کلاینت** و **یک سرور** را همزمان اجرا کنید.
- بله [محدودیت تعداد درخواست](https://bale.ai/dev) دارد. برنامه برای هر ربات سقف جداگانه دارد و روی خطای ۴۲۹ مکث می‌کند، اما تضمینی برای استفاده سنگین نیست. مقادیر در `LIMITS` داخل `bale_tunnel.py` قابل تغییر است.
- فایل‌های ارسالی در چت ربات‌ها باقی می‌مانند.

## امنیت

- `config.json` را هرگز commit یا منتشر نکنید. هر کس توکن‌ها را داشته باشد می‌تواند از سرور شما به‌عنوان پروکسی استفاده کند.
- سرور مقصدها را فیلتر نمی‌کند، پس دارنده توکن‌ها به سرویس‌های داخلی سرور (`127.0.0.1` و شبکه خصوصی) هم دسترسی دارد.
- رمزنگاری جداگانه‌ای وجود ندارد. محتوای غیر HTTPS و آدرس مقصدها برای بله قابل مشاهده است.
- اگر توکنی لو رفت، از `@botfather` آن را عوض کنید.
- مسئولیت رعایت قوانین و شرایط استفاده از سرویس بله با کاربر است.

## عیب‌یابی

| پیام / مشکل | معنی و راه حل |
|---|---|
| `partial mailbox read, retrying` | عادی است. بله پاسخ ناقص داده و دوباره خوانده می‌شود |
| `[LIMIT]` | ربات لیمیت شده و موقتاً کنار گذاشته شده است |
| `sendDocument rejected` | دکمه Start ربات را نزده‌اید یا `chat_id` اشتباه است |
| `getMyCommands rejected` | توکن اشتباه است |
| هیچ صفحه‌ای باز نمی‌شود | مطمئن شوید سرویس سرور فعال است (`systemctl status bale-vpn`) و `config.json` دو طرف یکی است |

## تست (بدون نیاز به ربات واقعی)

</div>

```bash
pip install -r requirements.txt
python tests/test_offline.py
```

<div dir="rtl">

این تست با یک بله ساختگی (همراه با خطا، تأخیر و لیمیت) کل مسیر را بررسی می‌کند و حدود یک دقیقه طول می‌کشد.

</div>

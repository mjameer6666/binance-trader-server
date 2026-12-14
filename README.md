# CYBER SHR 1K — AI Trader Server (Render ফ্রি, কার্ড ছাড়া)

ফোন বন্ধ থাকলেও সার্ভারে ট্রেডার চলবে। **ডিফল্ট DEMO** (কাগুজে টাকা)।
আসল টাকা (MAIN) বন্ধ থাকে, যতক্ষণ না তুমি নিজে চালু করো।
**লাভের কোনো গ্যারান্টি নেই।**

## যা যা আছে
- প্রতি ৬০ সেকেন্ডে ২০টি কয়েন স্ক্যান (Binance public kline, 15m)
- Ensemble সিগন্যাল: EMA 9/21 + RSI 14 + MACD, আত্মবিশ্বাস %
- DEMO paper trading, TP 3% / SL 2%, দৈনিক লস সীমা, সর্বোচ্চ অর্ডার সীমা (hard cap 50 USDT)
- শেখার লগ: `/learning` (বাংলায় কারণসহ)
- জরুরি বন্ধ: `POST /emergency-stop` (গোপন টোকেন লাগবে)

## Render-এ বসানো (ধাপে ধাপে)
1. এই ফোল্ডারটা GitHub repo-তে তোলো (নতুন repo হলেও চলবে)।
2. [render.com](https://render.com)-এ GitHub দিয়ে সাইনআপ করো — **কার্ড চায় না**।
3. **New + → Blueprint** → repo বেছে নাও। `render.yaml` নিজে থেকেই ফ্রি Web Service বানাবে।
   (Blueprint না হলে: New + → Web Service → repo → Plan: **Free** →
   Build: `pip install -r requirements.txt` →
   Start: `gunicorn app:app --bind 0.0.0.0:$PORT --workers 1 --threads 4`)
4. Environment-এ `ADMIN_TOKEN`-এ নিজের গোপন টোকেন বসাও (যেকোনো লম্বা গোপন লেখা)।
5. Deploy শেষ হলে লিংক পাবে, যেমন `https://cyber-shr-ai-trader.onrender.com`
   - `/health` — সার্ভার চলছে কিনা
   - `/status` — বাংলায় পুরো অবস্থা, লাইভ লাভ/ক্ষতি, সেরা সিগন্যাল
   - `/signals` — সব কয়েনের সিগন্যাল
   - `/learning` — শেখার লগ

## ঘুম ভাঙিয়ে রাখা (গুরুত্বপূর্ণ)
Render ফ্রি সার্ভিস ১৫ মিনিট কোনো ভিজিট না পেলে ঘুমিয়ে যায়।
[cron-job.org](https://cron-job.org)-এ ফ্রি অ্যাকাউন্ট খুলে প্রতি **১০ মিনিটে**
তোমার `/health` লিংকে GET পাঠানোর job বানাও — তাহলে ২৪/৭ জেগে থাকবে।
(মাসে ৭৫০ ফ্রি ঘণ্টা থাকে, একটা সার্ভিসের জন্য যথেষ্ট।)
তোমাকে নিজে কিছু চাপতে হবে না — job-টা অটোমেটিক চলবে।

## জরুরি বন্ধ
```
curl -X POST https://তোমার-লিংক.onrender.com/emergency-stop -H "X-Admin-Token: তোমার-টোকেন"
```
আবার চালু: একইভাবে `/resume`।

## MAIN (আসল টাকা) চালু করা — শুধু নিজের সিদ্ধান্তে
1. আগে DEMO-তে কয়েকদিন দেখো।
2. Render Environment-এ বসাও: `BINANCE_API_KEY`, `BINANCE_API_SECRET`,
   তারপর `MAIN_ENABLED=true`।
3. Binance API-তে **Withdrawal সবসময় বন্ধ** রাখো। শুধু Spot trading অনুমতি দাও।
4. সতর্কতা: Render-এর IP বদলায়, তাই Binance-এ IP whitelist বসালে অর্ডার আটকে যাবে।
   whitelist ছাড়া key ব্যবহারের ঝুঁকি বুঝে সিদ্ধান্ত নাও; ছোট অঙ্ক দিয়ে শুরু করো।
5. API secret কখনো কোডে, GitHub-এ বা চ্যাটে দিও না — শুধু Render Environment-এ।

## জানা সীমাবদ্ধতা
- Render ফ্রি ডিস্ক **অস্থায়ী (ephemeral)**: restart/redeploy হলে শেখার লগের ফাইল
  আর DEMO ব্যালেন্স রিসেট হতে পারে। মেমরির লগও restart-এ মুছে যায়।
- ফ্রি CPU ছোট (512MB RAM) — এই হালকা স্ক্যানারের জন্য যথেষ্ট।
- MAIN মোডে Spot market order হয়; TP/SL সার্ভার নিজে দেখে বিক্রি করে
  (সার্ভার ঘুমালে TP/SL দেরি হতে পারে — তাই ping job জরুরি)।

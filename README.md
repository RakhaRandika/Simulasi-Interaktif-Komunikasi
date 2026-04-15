# Simulasi Interaktif Model Komunikasi pada Sistem Terdistribusi

Proyek ini adalah simulasi web interaktif berbasis React untuk membandingkan dua model komunikasi utama dalam sistem terdistribusi:

1. Request-Response (RR)
2. Publish-Subscribe (PS)

Simulasi dibuat untuk menunjukkan dampak model komunikasi terhadap aliran data, ketahanan terhadap packet loss, latensi, throughput, dan urutan pesan.

## Tujuan Simulasi

1. Memberikan pemahaman praktis tentang perbedaan pola komunikasi sinkron vs asinkron.
2. Memvisualisasikan bagaimana pesan dikirim, diproses, dan diterima pada jaringan terdistribusi.
3. Menyediakan mekanisme perbandingan real-time melalui metrik kuantitatif.
4. Mengangkat skenario dunia nyata: smart city alerting dan pusat komando layanan warga.

## Alasan Pemilihan Model

1. Request-Response relevan untuk operasi transaksional (contoh: request status, validasi data, layanan API).
2. Publish-Subscribe relevan untuk distribusi event ke banyak konsumen secara asinkron (contoh: notifikasi, monitoring, IoT).
3. Keduanya mewakili trade-off arsitektur yang umum dipilih pada sistem terdistribusi nyata.

## Komponen Sistem

### Model Request-Response

1. Client: pengirim request.
2. Server: penerima request dan pengirim response.
3. Jaringan: memodelkan delay dan probabilitas loss.

### Model Publish-Subscribe

1. Publisher: penghasil event.
2. Broker: perantara event untuk fan-out.
3. Subscriber: penerima event.
4. Jaringan: memodelkan delay dan probabilitas loss per jalur.

## Implementasi Logika Interaksi

### Request-Response

1. Client mengirim request ke server.
2. Request bisa gagal (drop) di jaringan.
3. Jika request sampai, server memproses berdasarkan `processingTick`.
4. Server mengirim response ke client.
5. Response juga bisa gagal (drop).
6. Jika sampai, flow dihitung sukses dan latensi round-trip dicatat.

### Publish-Subscribe

1. Publisher mengirim event ke broker.
2. Event bisa gagal (drop) sebelum broker.
3. Jika sampai, broker melakukan fan-out ke semua subscriber.
4. Tiap jalur fan-out punya peluang gagal (drop) masing-masing.
5. Pesan yang sampai dihitung sebagai delivery sukses dan latensi dicatat.

## Representasi Visual

1. Dua panel visual berdampingan: RR dan PS.
2. Node jaringan ditampilkan sebagai entitas (client/server/publisher/broker/subscriber).
3. Paket bergerak sebagai titik animasi dari node asal ke node tujuan.
4. Warna paket membedakan jenis pesan, sedangkan warna merah menandakan drop.

## Interaksi Pengguna

Pengguna dapat mengubah parameter simulasi dengan slider:

1. Jumlah client RR.
2. Jumlah subscriber PS.
3. Traffic per tick.
4. Maksimum latensi jaringan.
5. Waktu proses node.
6. Probabilitas packet loss.

Kontrol utama:

1. Mulai Auto / Pause.
2. Langkah Tunggal (single-step).
3. Reset.

## Mekanisme Perbandingan

Simulasi menampilkan metrik per model secara real-time:

1. Throughput.
2. Rata-rata latency.
3. Success rate.
4. Total flow/publish dimulai.
5. Total sukses dan gagal.
6. Breakdown kegagalan (request drop/response drop untuk RR).

Selain metrik numerik, tersedia log urutan pesan untuk RR dan PS.

## Cara Menjalankan

Pastikan Node.js versi modern sudah terpasang.

```bash
npm install
npm run dev
```

Buka alamat lokal yang ditampilkan Vite (biasanya `http://localhost:5173`).

Untuk build produksi:

```bash
npm run build
npm run preview
```

## Struktur Berkas Utama

1. `src/App.jsx`: mesin simulasi, logika event, visualisasi, kontrol, metrik.
2. `src/style.css`: tema visual, layout dashboard, gaya panel dan animasi.
3. `src/main.js`: entry point React.

## Cara Menginterpretasi Hasil

1. Naikkan `lossRate` untuk melihat model mana yang lebih tahan terhadap kegagalan jalur.
2. Naikkan `subscribers` untuk melihat karakteristik fan-out pada PS.
3. Bandingkan `RR Avg Latency` vs `PS Avg Latency` pada beban sama.
4. Amati log urutan pesan untuk memahami titik kegagalan dominan.

## Kreativitas dan Relevansi Dunia Nyata

Skenario menggabungkan dua kebutuhan nyata dalam smart city:

1. Layanan request-response warga ke command center.
2. Broadcast notifikasi kejadian ke banyak perangkat melalui broker.

Pendekatan ini menunjukkan bahwa arsitektur terdistribusi sering menggunakan kombinasi model komunikasi, bukan satu model tunggal.

## Catatan Akademik

Jika digunakan untuk pengumpulan tugas, sertakan:

1. Screenshot panel visual saat parameter berbeda.
2. Cuplikan hasil metrik sebelum/sesudah perubahan parameter.
3. Ringkasan analisis: kapan RR lebih cocok, kapan PS lebih cocok.

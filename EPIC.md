[EPIC-001] Real-Time Fleet Telemetry UDP Ingress Engine

📖 Background & Business Context

Saat ini, armada logistik kita (10,000+ truk) mengirimkan data GPS, kecepatan, dan suhu mesin menggunakan protokol HTTP REST API. Hal ini menyebabkan overhead TCP yang terlalu besar dan membuat server sering down saat peak hour.

Kita akan bermigrasi menggunakan UDP (User Datagram Protocol) agar truk dapat menembakkan data (fire-and-forget) setiap 1 detik tanpa membebani server dengan proses handshake. Tugas utama Epic ini adalah membangun Go UDP Ingress Engine yang super ringan, cepat, dan sanggup menahan throughput tinggi.

🛠️ High-Level Architecture

IoT Device (Truk) mengirim UDP packet berisi JSON/Binary (DeviceID, Lat, Long, Speed, Timestamp).

Go UDP Engine (Fokus Lo) menerima raw packet, memvalidasi format, lalu memasukkannya ke dalam internal buffer.

Data Sinks (Output):

Go meneruskan data real-time ke Redis (agar Dashboard Web bisa melihat posisi terakhir truk).

Go meneruskan raw data ke Kafka (untuk disimpan ke Data Warehouse / InfluxDB sebagai histori).

⚠️ Common Problems (Technical Challenges buat Lo)

Sebagai engineer yang mengerjakan ini, lo harus mendesain sistem yang kebal terhadap masalah-masalah dunia nyata berikut:

The "Blocking Sink" Problem
Menulis ke Redis atau Kafka butuh waktu (misal 5-10ms). Jika Goroutine yang membaca UDP langsung bertugas menulis ke Redis, pembacaan UDP akan tertahan (blocking) dan paket dari truk lain akan dropped (hilang) oleh OS.
Target Solusi: Lo harus merancang pola Worker Pool atau sistem antrian menggunakan Buffered Channels.

The Time Machine (Out-of-Order Packets)
UDP tidak menjamin urutan. Truk A mengirim paket pada detik ke-1, lalu detik ke-2, lalu detik ke-3. Tapi karena rute jaringan internet berbeda, server lo mungkin menerimanya dengan urutan: detik 1 -> detik 3 -> detik 2.
Target Solusi: Jika lo langsung menimpa koordinat di Redis, truk di peta akan terlihat jalan mundur! Lo butuh validasi Timestamp sebelum memproses/mengupdate state.

Garbage Collection (GC) Pressure
Dengan 10,000 paket per detik, jika lo selalu membuat make([]byte, 1024) untuk setiap paket baru, Garbage Collector Golang akan bekerja terlalu keras dan menyebabkan CPU spike.
Target Solusi: Implementasi sync.Pool untuk mendaur ulang slice byte.

Malformed Packets (Junk Data)
Internet itu liar. Port UDP lo bakal di-scan oleh bot, atau sensor truk rusak dan mengirim corrupt data.
Target Solusi: Engine lo tidak boleh panic (crash) hanya karena gagal melakukan json.Unmarshal atau karena format byte tidak sesuai.

✅ Acceptance Criteria

[ ] Engine dapat berjalan (listen) pada port UDP yang ditentukan.

[ ] Mampu menangani koneksi konstan tanpa memory leak atau Goroutine leak (graceful shutdown berfungsi).

[ ] Engine memiliki arsitektur yang memisahkan layer "pembaca jaringan (Transport)" dan layer "pemroses data (Worker/Event Router)".

[ ] Terdapat mekanisme validasi urutan waktu (menolak stale data).

[ ] (Simulasi) Mampu melempar hasil pemrosesan ke mock function (sebagai pengganti Redis/Kafka sementara).
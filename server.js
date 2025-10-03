// ===== 1. INISIALISASI =====
// Memanggil paket-paket yang kita butuhkan
const express = require('express');
const http = require('http');
const mqtt = require('mqtt'); // <-- PERBAIKAN ADA DI BARIS INI
const { Server } = require("socket.io");
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

// Membuat aplikasi Express
const app = express();
// Membuat server HTTP dari aplikasi Express
const server = http.createServer(app);
// Membuat instance Socket.IO yang terhubung ke server HTTP
const io = new Server(server);

const PORT = 3000; // Port yang akan digunakan oleh server

// Menyajikan File Statis (HTML, CSS, JS) dari Folder Proyek
app.use(express.static(path.join(__dirname)));


// ===== 2. SETUP DATABASE (SQLite) =====
const db = new sqlite3.Database('./monitoring.db', sqlite3.OPEN_READWRITE | sqlite3.OPEN_CREATE, (err) => {
    if (err) {
        console.error("Error saat membuka database", err.message);
    } else {
        console.log('Terhubung ke database SQLite.');
        // Membuat tabel dengan semua kolom yang dibutuhkan
        db.run('CREATE TABLE IF NOT EXISTS sensor_data (' +
            'id INTEGER PRIMARY KEY AUTOINCREMENT,' +
            'timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,' +
            'suhu REAL,' +
            'kelembaban_udara REAL,' +
            'kelembaban_tanah REAL,' +
            'status_tanaman TEXT,' +
            'umur INTEGER,' +
            'status_pompa TEXT,' +
            'status_pemupukan TEXT,' +
            'foto TEXT' +
            ')', (err) => {
            if (err) {
                console.error("Error saat membuat tabel", err.message);
            } else {
                console.log("Tabel 'sensor_data' siap dengan skema terbaru.");
            }
        });
    }
});

// ===== 3. SETUP KONEKSI MQTT =====
const client = mqtt.connect('mqtt://localhost');

client.on('connect', () => {
    console.log('Terhubung ke MQTT Broker.');
    // Subscribe ke topik sensor dari ESP32
    client.subscribe('tanaman/sensor', (err) => {
        if (!err) console.log('Berhasil subscribe ke topik "tanaman/sensor"');
    });
    // Subscribe ke topik foto dari Raspberry Pi
    client.subscribe('tanaman/foto', (err) => {
        if (!err) console.log('Berhasil subscribe ke topik "tanaman/foto"');
    });
});

// ===== 4. MENANGANI PESAN MASUK DARI MQTT =====
client.on('message', (topic, message) => {
    const dataString = message.toString();

    if (topic === 'tanaman/sensor') {
        console.log(`Pesan diterima dari topik "tanaman/sensor": ${dataString}`);
        try {
            const data = JSON.parse(dataString);
            io.emit('sensorData', data);
            console.log('Data sensor dipancarkan ke klien web via WebSocket.');

            const stmt = db.prepare("INSERT INTO sensor_data (suhu, kelembaban_udara, kelembaban_tanah, status_tanaman, umur, status_pompa, status_pemupukan) VALUES (?, ?, ?, ?, ?, ?, ?)");
            stmt.run(data.suhu, data.kelembaban_udara, data.kelembaban_tanah, data.status_tanaman, data.umur, data.status_pompa, data.status_pemupukan, (err) => {
                if (err) return console.error("Gagal menyimpan data sensor ke DB:", err.message);
                console.log('Data sensor berhasil disimpan ke database.');
            });
            stmt.finalize();
        } catch (e) {
            console.error('Gagal mem-parsing JSON sensor atau memproses pesan:', e);
        }
    } else if (topic === 'tanaman/foto') {
        console.log(`Pesan diterima dari topik "tanaman/foto": ${dataString}`);
        try {
            const data = JSON.parse(dataString);
            const namaFileFoto = data.foto;

            if (namaFileFoto) {
                const sql = 'UPDATE sensor_data SET foto = ? WHERE id = (SELECT MAX(id) FROM sensor_data)';
                db.run(sql, [namaFileFoto], function (err) {
                    if (err) return console.error("Gagal update nama foto ke DB:", err.message);
                    console.log(`Nama file foto '${namaFileFoto}' berhasil ditambahkan ke baris data terakhir.`);
                });
            }
        } catch (e) {
            console.error('Gagal mem-parsing JSON foto atau memproses pesan:', e);
        }
    }
});


// ===== 5. MEMBUAT API ENDPOINT UNTUK DATA HISTORIS =====
app.get('/api/data/historis', (req, res) => {
    const sql = "SELECT *, strftime('%Y-%m-%d %H:%M:%S', timestamp, 'localtime') as formatted_timestamp FROM sensor_data ORDER BY id DESC LIMIT 100";
    db.all(sql, [], (err, rows) => {
        if (err) {
            res.status(500).send("Error saat mengambil data dari database");
            return console.error(err.message);
        }
        res.json(rows);
    });
});

// ===== 6. MENANGANI KONEKSI WEBSOCKET DARI KLIEN =====
io.on('connection', (socket) => {
    console.log('Seorang pengguna terhubung via WebSocket, id:', socket.id);
    socket.on('disconnect', () => {
        console.log('Pengguna terputus, id:', socket.id);
    });
});

// ===== 7. MENJALANKAN SERVER =====
server.listen(PORT, () => {
    console.log(`Server berjalan di http://localhost:${PORT}`);
    console.log('Buka browser dan arahkan ke alamat tersebut untuk melihat dashboard.');
});
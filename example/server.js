// CJS 用法:
const SMBLike = require('../src/SMBLike');

// ESM 用法(把上面換成這行):
// import SMBLike from '../src/SMBLike.mjs';

const express = require('express');
const cors    = require('cors');

const smb = new SMBLike({
  storageRoot: './storage',
  chunksRoot:  './chunks',
  tmpRoot:     './tmp',
  // chunkLimit: 50 * 1024 * 1024,  // 預設 50 MB
});

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static('public'));

// 查詢斷點
app.get('/api/upload-state', async (req, res) => {
  try   { res.json({ ok: true,  ...await smb.uploadState(req.query.uploadId) }); }
  catch (err) { res.status(err.status || 400).json({ ok: false, error: err.message }); }
});

// 分塊上傳
app.post('/api/upload-chunk', async (req, res) => {
  try   { res.json({ ok: true,  ...await smb.receiveChunk(req, res) }); }
  catch (err) { res.status(err.status || 500).json({ ok: false, error: err.message }); }
});

// 單次上傳(小檔案)
app.post('/api/upload', async (req, res) => {
  try   { res.json({ ok: true,  ...await smb.receiveFile(req, res) }); }
  catch (err) { res.status(err.status || 500).json({ ok: false, error: err.message }); }
});

// 列出檔案(直接讀 stat,不依賴任何 sidecar)
app.get('/api/files', async (req, res) => {
  try   { res.json({ ok: true, files: await smb.listFiles() }); }
  catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

// 下載(支援 Range,Content-Disposition 用 path.basename)
app.get('/api/download', async (req, res) => {
  try   { await smb.streamFile(req, res); }
  catch (err) { if (!res.headersSent) res.status(500).json({ ok: false, error: err.message }); }
});

// 刪除
app.delete('/api/files', async (req, res) => {
  try   { await smb.deleteFile(req.query.path); res.json({ ok: true }); }
  catch (err) { res.status(err.status || 500).json({ ok: false, error: err.message }); }
});

// 下載時順便驗 SHA-256(選用,會多花時間)
app.get('/api/checksum', async (req, res) => {
  try   { res.json({ ok: true, sha256: await smb.sha256(smb.resolvePath(req.query.path)) }); }
  catch (err) { res.status(500).json({ ok: false, error: err.message }); }
});

// eslint-disable-next-line no-unused-vars
app.use((err, req, res, next) => {
  if (!res.headersSent) res.status(500).json({ ok: false, error: err.message });
});

app.listen(3000, () => console.log('http://localhost:3000'));

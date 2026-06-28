'use strict';

const fs     = require('fs');
const fsp    = fs.promises;
const path   = require('path');
const crypto = require('crypto');
const multer = require('multer');

class SMBLike {
  /**
   * @param {object} opts
   * @param {string} [opts.storageRoot]  최終檔案目錄   (預設 ./storage)
   * @param {string} [opts.chunksRoot]   分塊暫存目錄   (預設 ./chunks)
   * @param {string} [opts.tmpRoot]      multer 暫存    (預設 ./tmp)
   * @param {number} [opts.chunkLimit]   單塊大小上限   (預設 50 MB)
   */
  constructor(opts = {}) {
    this.storageRoot = path.resolve(opts.storageRoot || './storage');
    this.chunksRoot  = path.resolve(opts.chunksRoot  || './chunks');
    this.tmpRoot     = path.resolve(opts.tmpRoot     || './tmp');
    this.chunkLimit  = opts.chunkLimit ?? (50 * 1024 * 1024);

    this._locks = new Map();
    this._initDirs();
    this._initMulter();
  }

  // ─── 初始化 ──────────────────────────────────────────────────────────────

  _initDirs() {
    for (const d of [this.storageRoot, this.chunksRoot, this.tmpRoot])
      if (!fs.existsSync(d)) fs.mkdirSync(d, { recursive: true });
  }

  _initMulter() {
    const storage = multer.diskStorage({
      destination: (req, file, cb) => cb(null, this.tmpRoot),
      filename:    (req, file, cb) => cb(null, `${Date.now()}.${Math.random().toString(36).slice(2)}.part`),
    });
    this._multer = multer({ storage, limits: { fileSize: this.chunkLimit } });
  }

  // ─── 路徑工具 ────────────────────────────────────────────────────────────

  /** 把相對路徑安全解析到 storageRoot 下(防路徑穿越) */
  resolvePath(relativePath) {
    const norm     = path.normalize(relativePath || '').replace(/^([./\\]+)+/, '');
    const resolved = path.resolve(this.storageRoot, norm);
    if (!resolved.startsWith(this.storageRoot)) throw new Error('非法路徑');
    return resolved;
  }

  _uploadDir(id)    { return path.join(this.chunksRoot, id); }
  _statePath(id)    { return path.join(this._uploadDir(id), 'state.json'); }
  _chunkPath(id, i) { return path.join(this._uploadDir(id), `${i}.chunk`); }

  // ─── 鎖 ──────────────────────────────────────────────────────────────────

  async _withLock(key, fn) {
    while (this._locks.get(key)) await this._locks.get(key);
    let release;
    const p = new Promise(r => (release = r));
    this._locks.set(key, p);
    try   { return await fn(); }
    finally { this._locks.delete(key); release(); }
  }

  // ─── 工具 ────────────────────────────────────────────────────────────────

  /** 串流計算 SHA-256,不把整個檔案讀進記憶體 */
  sha256(filePath) {
    return new Promise((resolve, reject) => {
      const h = crypto.createHash('sha256');
      fs.createReadStream(filePath)
        .on('data', c => h.update(c))
        .on('end',  () => resolve(h.digest('hex')))
        .on('error', reject);
    });
  }

  _runMulter(field, req, res) {
    return new Promise((resolve, reject) =>
      this._multer.single(field)(req, res, err => err ? reject(err) : resolve())
    );
  }

  async _readState(id) {
    try   { return JSON.parse(await fsp.readFile(this._statePath(id), 'utf-8')); }
    catch { return null; }
  }

  async _writeState(id, state) {
    await fsp.mkdir(this._uploadDir(id), { recursive: true });
    await fsp.writeFile(this._statePath(id), JSON.stringify(state, null, 2), 'utf-8');
  }

  // ─── 公開 API ─────────────────────────────────────────────────────────────

  /**
   * 查詢分塊斷點狀態。
   * 前端在開始上傳前呼叫,得知哪些 chunk 已在伺服器端可以跳過。
   *
   * @param   {string} uploadId
   * @returns {{ exists: boolean, receivedChunks: number[], totalChunks?: number }}
   */
  async uploadState(uploadId) {
    if (!uploadId) throw Object.assign(new Error('uploadId 必填'), { status: 400 });
    const state = await this._readState(uploadId);
    if (!state) return { exists: false, receivedChunks: [] };
    return { exists: true, receivedChunks: state.receivedChunks, totalChunks: state.totalChunks };
  }

  /**
   * 接收單一 chunk(分塊上傳主路由)。
   * 內部自動跑 multer,field name 為 "chunk"。
   *
   * multipart 欄位:
   *   chunk, uploadId, chunkIndex, totalChunks,
   *   chunkChecksum(選填), relativePath, lastModified, totalSize
   *
   * @returns {{ done: boolean, receivedChunks?: number[], totalChunks?: number, file?: object }}
   */
  async receiveChunk(req, res) {
    await this._runMulter('chunk', req, res);
    if (!req.file) throw Object.assign(new Error('沒有收到 chunk'), { status: 400 });

    const { uploadId, chunkIndex: ci, totalChunks: tc,
            chunkChecksum, relativePath, lastModified, totalSize } = req.body;

    if (!uploadId || ci == null || !tc || !relativePath)
      throw Object.assign(new Error('缺少必要欄位'), { status: 400 });

    const chunkIndex  = Number(ci);
    const totalChunks = Number(tc);
    const tmpPath     = req.file.path;

    try {
      if (chunkChecksum) {
        const actual = await this.sha256(tmpPath);
        if (actual !== chunkChecksum.toLowerCase()) {
          await fsp.unlink(tmpPath).catch(() => {});
          throw Object.assign(new Error(`chunk ${chunkIndex} checksum 不符`), { status: 409 });
        }
      }

      await fsp.mkdir(this._uploadDir(uploadId), { recursive: true });
      await fsp.rename(tmpPath, this._chunkPath(uploadId, chunkIndex));

      await this._withLock(`state:${uploadId}`, async () => {
        let s = await this._readState(uploadId);
        if (!s) s = { uploadId, relativePath, lastModified: Number(lastModified),
                      totalChunks, totalSize: Number(totalSize),
                      receivedChunks: [], createdAt: new Date().toISOString() };
        if (!s.receivedChunks.includes(chunkIndex)) s.receivedChunks.push(chunkIndex);
        await this._writeState(uploadId, s);
      });

      const state   = await this._readState(uploadId);
      const allDone = state.receivedChunks.length === totalChunks;

      if (allDone) {
        const file = await this._withLock(`assemble:${uploadId}`, () =>
          this._assemble(uploadId, state)
        );
        return { done: true, file };
      }

      return { done: false, receivedChunks: state.receivedChunks, totalChunks };
    } catch (err) {
      await fsp.unlink(tmpPath).catch(() => {});
      throw err;
    }
  }

  /**
   * 單次上傳(小檔案 / 不需斷點的場合)。
   * field name: "file"。multipart 欄位: file, relativePath, lastModified, checksum(選填)
   *
   * @returns {{ file: object }}
   */
  async receiveFile(req, res) {
    await this._runMulter('file', req, res);
    if (!req.file) throw Object.assign(new Error('沒有收到檔案'), { status: 400 });

    const relativePath   = req.body.relativePath || req.file.originalname;
    const lastModifiedMs = Number(req.body.lastModified) || Date.now();
    const clientChecksum = (req.body.checksum || '').toLowerCase();
    const tmpPath        = req.file.path;
    const finalPath      = this.resolvePath(relativePath);

    return this._withLock(finalPath, async () => {
      const serverChecksum = await this.sha256(tmpPath);
      if (clientChecksum && clientChecksum !== serverChecksum) {
        await fsp.unlink(tmpPath).catch(() => {});
        throw Object.assign(new Error('checksum 不一致'), { status: 409 });
      }

      await fsp.mkdir(path.dirname(finalPath), { recursive: true });
      await fsp.rename(tmpPath, finalPath);

      const mtime = new Date(lastModifiedMs);
      await fsp.utimes(finalPath, mtime, mtime);
      const stat = await fsp.stat(finalPath);

      return {
        file: {
          relativePath: path.relative(this.storageRoot, finalPath).split(path.sep).join('/'),
          size: stat.size,
          mtime: mtime.toISOString(),
          sha256: serverChecksum,
        },
      };
    });
  }

  /**
   * 列出 storageRoot 下所有已完成的檔案。
   * 直接讀 filesystem stat,不依賴 sidecar。
   *
   * @returns {{ relativePath: string, size: number, mtime: string }[]}
   */
  async listFiles() {
    const list = [];
    const walk = async (dir) => {
      let entries;
      try   { entries = await fsp.readdir(dir, { withFileTypes: true }); }
      catch { return; }
      for (const e of entries) {
        const full = path.join(dir, e.name);
        if (e.isDirectory()) { await walk(full); continue; }
        if (!e.isFile())     continue;
        const stat = await fsp.stat(full);
        list.push({
          relativePath: path.relative(this.storageRoot, full).split(path.sep).join('/'),
          size:  stat.size,
          mtime: stat.mtime.toISOString(), // utimes 已還原成來源 mtime
        });
      }
    };
    await walk(this.storageRoot);
    return list;
  }

  /**
   * 把檔案串流給 Response,支援 HTTP Range。
   * 直接傳入 req/res,不回傳值。req.query.path 為相對路徑。
   */
  async streamFile(req, res) {
    const filePath = this.resolvePath(req.query.path || '');
    const stat     = await fsp.stat(filePath).catch(() => null);
    if (!stat?.isFile()) { res.status(404).json({ ok: false, error: '檔案不存在' }); return; }

    const name = path.basename(filePath);
    const enc  = encodeURIComponent(name);
    res.setHeader('Content-Disposition', `attachment; filename="${enc}"; filename*=UTF-8''${enc}`);
    res.setHeader('Last-Modified',   stat.mtime.toUTCString());
    res.setHeader('Accept-Ranges',   'bytes');

    const range = req.headers.range;
    if (range) {
      const [, s, e] = /bytes=(\d*)-(\d*)/.exec(range) || [];
      const start = s ? parseInt(s, 10) : 0;
      const end   = e ? Math.min(parseInt(e, 10), stat.size - 1) : stat.size - 1;
      res.status(206);
      res.setHeader('Content-Range',  `bytes ${start}-${end}/${stat.size}`);
      res.setHeader('Content-Length', end - start + 1);
      fs.createReadStream(filePath, { start, end }).pipe(res);
    } else {
      res.setHeader('Content-Length', stat.size);
      fs.createReadStream(filePath).pipe(res);
    }
  }

  /**
   * 刪除檔案。
   * @param {string} relativePath
   */
  async deleteFile(relativePath) {
    await fsp.unlink(this.resolvePath(relativePath)).catch(() => {});
  }

  // ─── 內部:組裝所有 chunk → atomic rename ─────────────────────────────────

  async _assemble(uploadId, state) {
    const { relativePath, lastModified, totalChunks } = state;
    const finalPath   = this.resolvePath(relativePath);
    const assemblyTmp = path.join(this.tmpRoot, `${uploadId}.assembling`);

    await fsp.mkdir(path.dirname(finalPath), { recursive: true });

    const ws = fs.createWriteStream(assemblyTmp);
    await new Promise((resolve, reject) => {
      ws.on('error', reject);
      ws.on('finish', resolve);
      let idx = 0;
      const next = () => {
        if (idx >= totalChunks) { ws.end(); return; }
        fs.createReadStream(this._chunkPath(uploadId, idx))
          .on('error', reject)
          .on('end',   () => { idx++; next(); })
          .pipe(ws, { end: false });
      };
      next();
    });

    await fsp.rename(assemblyTmp, finalPath);

    const mtime = new Date(lastModified);
    await fsp.utimes(finalPath, mtime, mtime);

    const [sha256, stat] = await Promise.all([
      this.sha256(finalPath),
      fsp.stat(finalPath),
    ]);

    // chunks 暫存清空,不保留任何 sidecar
    await fsp.rm(this._uploadDir(uploadId), { recursive: true, force: true }).catch(() => {});

    return {
      relativePath: path.relative(this.storageRoot, finalPath).split(path.sep).join('/'),
      size:  stat.size,
      mtime: mtime.toISOString(),
      sha256,
    };
  }
}

module.exports = SMBLike;

// ESM wrapper — 讓使用 "type": "module" 的專案可以直接 import
import { createRequire } from 'module';
const require = createRequire(import.meta.url);
const SMBLike = require('./SMBLike.js');
export default SMBLike;
export { SMBLike };

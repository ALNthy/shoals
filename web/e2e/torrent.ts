// E2E 测试数据工具（M28）：在 Node 侧生成真实 `.torrent`（bencode + SHA-1 piece 哈希）
// 并把对应完整数据预置到 serve 的输出目录，使上传后经重校验直接进入 `seeding`。

import { createHash } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'

/** bencode 字节串。 */
function bytes(value: string | Buffer): Buffer {
  const buf = typeof value === 'string' ? Buffer.from(value, 'utf8') : value
  return Buffer.concat([Buffer.from(`${buf.length}:`, 'ascii'), buf])
}

/** bencode 整数。 */
function integer(value: number): Buffer {
  return Buffer.from(`i${value}e`, 'ascii')
}

/** 生成确定性测试数据：第 i 字节 = ((i * 31 + seed) % 256)。 */
export function makeData(length: number, seed = 7): Buffer {
  const data = Buffer.alloc(length)
  for (let i = 0; i < length; i++) data[i] = (i * 31 + seed) & 0xff
  return data
}

/** 构造单文件 `.torrent` 字节（真实 piece SHA-1 哈希，无 tracker）。 */
export function singleFileTorrent(name: string, data: Buffer, pieceLength = 16384): Buffer {
  const pieces: Buffer[] = []
  for (let offset = 0; offset < data.length; offset += pieceLength) {
    pieces.push(createHash('sha1').update(data.subarray(offset, offset + pieceLength)).digest())
  }
  const info = Buffer.concat([
    Buffer.from('d', 'ascii'),
    bytes('length'),
    integer(data.length),
    bytes('name'),
    bytes(name),
    bytes('piece length'),
    integer(pieceLength),
    bytes('pieces'),
    bytes(Buffer.concat(pieces)),
    Buffer.from('e', 'ascii'),
  ])
  return Buffer.concat([Buffer.from('d', 'ascii'), bytes('info'), info, Buffer.from('e', 'ascii')])
}

/**
 * 在 `torrentDir` 写入 `<name>.torrent` 并在 `outDir` 预置完整数据文件；返回 torrent 文件路径。
 */
export function prepareSingleFileTorrent(
  torrentDir: string,
  outDir: string,
  name: string,
  length: number,
  seed = 7,
): string {
  const data = makeData(length, seed)
  writeFileSync(join(outDir, name), data)
  const torrentPath = join(torrentDir, `${name}.torrent`)
  writeFileSync(torrentPath, singleFileTorrent(name, data))
  return torrentPath
}

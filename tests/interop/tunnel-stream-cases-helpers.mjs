import { randomBytes } from "node:crypto";

export function authCallback(fields) {
  return (callback) => callback(fields);
}

export function uniqueSubdomain(prefix) {
  return `${prefix}${randomBytes(5).toString("hex")}`;
}

export function binaryChunk(seed, length) {
  const buffer = Buffer.alloc(length);
  for (let index = 0; index < length; index += 1) {
    buffer[index] = (seed + index * 37) & 0xff;
  }
  return buffer;
}

export function chunkSpec(bytes, encoding = "buffer") {
  if (encoding === "base64") {
    return { wire: bytes.toString("base64"), encoding, bytes: Buffer.from(bytes) };
  }
  return { wire: bytes, encoding: "buffer", bytes: Buffer.from(bytes) };
}

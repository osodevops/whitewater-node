export interface Codec<T> {
  /** Serialize one value to wire bytes. */
  encode(value: T): Buffer;
  /** Deserialize wire bytes to a value. */
  decode(data: Buffer): T;
}

/** Simple scalar key types permitted as StateStore primary keys (no plain objects or class instances). */
export type SimpleStoreKey = string | Buffer | Uint8Array | number | bigint | boolean;

/** Marker codec for canonical simple scalar keys permitted as StateStore primary keys. */
export interface SimpleKeyCodec<T extends SimpleStoreKey> extends Codec<T> {
  readonly isSimpleKeyCodec: true;
}

class Utf8Codec implements SimpleKeyCodec<string> {
  readonly isSimpleKeyCodec = true as const;
  encode(value: string): Buffer {
    if (typeof value !== "string") {
      throw new TypeError(`StateStore utf8 key must be a string, got ${typeof value}`);
    }
    return Buffer.from(value, "utf8");
  }
  decode(data: Buffer): string {
    return data.toString("utf8");
  }
}

class BytesCodec implements SimpleKeyCodec<Buffer> {
  readonly isSimpleKeyCodec = true as const;
  encode(value: Buffer): Buffer {
    const raw: unknown = value;
    if (!Buffer.isBuffer(raw) && !(raw instanceof Uint8Array)) {
      throw new TypeError(`StateStore bytes key must be a Buffer/Uint8Array, got ${typeof value}`);
    }
    return Buffer.isBuffer(value) ? value : Buffer.from(value);
  }
  decode(data: Buffer): Buffer {
    return data;
  }
}

class Int64Codec implements SimpleKeyCodec<bigint> {
  readonly isSimpleKeyCodec = true as const;
  encode(value: bigint): Buffer {
    if (typeof value !== "bigint") {
      throw new TypeError(`StateStore int64 key must be a bigint, got ${typeof value}`);
    }
    const buffer = Buffer.alloc(8);
    buffer.writeBigInt64LE(value);
    return buffer;
  }
  decode(data: Buffer): bigint {
    return data.readBigInt64LE(0);
  }
}

class Int32Codec implements SimpleKeyCodec<number> {
  readonly isSimpleKeyCodec = true as const;
  encode(value: number): Buffer {
    if (typeof value !== "number" || !Number.isInteger(value)) {
      throw new TypeError(`StateStore int32 key must be an integer number`);
    }
    const buffer = Buffer.alloc(4);
    buffer.writeInt32BE(value);
    return buffer;
  }
  decode(data: Buffer): number {
    return data.readInt32BE(0);
  }
}

class BoolCodec implements SimpleKeyCodec<boolean> {
  readonly isSimpleKeyCodec = true as const;
  encode(value: boolean): Buffer {
    if (typeof value !== "boolean") {
      throw new TypeError(`StateStore bool key must be a boolean`);
    }
    return Buffer.from([value ? 1 : 0]);
  }
  decode(data: Buffer): boolean {
    if (data.length !== 1 || (data[0] !== 0 && data[0] !== 1)) {
      throw new RangeError("bool key must be 1 byte (0/1)");
    }
    return data[0] === 1;
  }
}

class JsonCodec<T> implements Codec<T> {
  encode(value: T): Buffer {
    return Buffer.from(JSON.stringify(value), "utf8");
  }
  decode(data: Buffer): T {
    return JSON.parse(data.toString("utf8")) as T;
  }
}

class CustomCodec<T> implements Codec<T> {
  constructor(
    private readonly encoder: (value: T) => Buffer,
    private readonly decoder: (data: Buffer) => T,
  ) {}
  encode(value: T): Buffer {
    return this.encoder(value);
  }
  decode(data: Buffer): T {
    return this.decoder(data);
  }
}

export function requireSimpleKeyCodec<K>(codec: Codec<K>): SimpleKeyCodec<K & SimpleStoreKey> {
  if (codec && (codec as Partial<SimpleKeyCodec<SimpleStoreKey>>).isSimpleKeyCodec === true) {
    return codec as SimpleKeyCodec<K & SimpleStoreKey>;
  }
  throw new TypeError(
    "StateStore primary keys require a simple-key Codec (codecs.utf8(), bytes(), int64(), int32(), or bool()); " +
      "class/object codecs are supported on Feed keys, not StateStore keys",
  );
}

export const codecs = {
  utf8: (): SimpleKeyCodec<string> => new Utf8Codec(),
  bytes: (): SimpleKeyCodec<Buffer> => new BytesCodec(),
  json: <T>(): Codec<T> => new JsonCodec<T>(),
  custom: <T>(
    encode: (value: T) => Buffer,
    decode: (data: Buffer) => T,
  ): Codec<T> => new CustomCodec<T>(encode, decode),
  int64: (): SimpleKeyCodec<bigint> => new Int64Codec(),
  int32: (): SimpleKeyCodec<number> => new Int32Codec(),
  bool: (): SimpleKeyCodec<boolean> => new BoolCodec(),
} as const;

export function textMetadata(
  metadata: Record<string, string>,
): Record<string, Buffer> {
  const encoded: Record<string, Buffer> = {};
  for (const [name, value] of Object.entries(metadata)) {
    encoded[name] = Buffer.from(value, "utf8");
  }
  return encoded;
}

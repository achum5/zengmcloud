// A .ZIP FILE'S FILES, read in the browser: each one's path in the zip and
// its bytes. Stored or deflated (what every zip tool makes); a folder, an
// encrypted file, or one packed some other way is left out. `want` picks
// the ones worth opening, from their paths.

export type ZipFile = { name: string; data: Uint8Array<ArrayBuffer> };

const END = 0x06054b50;
const CENTRAL = 0x02014b50;
const LOCAL = 0x04034b50;
// (A size this full is a zip64's, kept somewhere else: not read here.)
const FULL = 0xffffffff;

const inflate = async (
	data: Uint8Array<ArrayBuffer>,
): Promise<Uint8Array<ArrayBuffer>> => {
	if (typeof DecompressionStream === "undefined") {
		throw new Error("This browser can't open zip files");
	}
	const stream = new Blob([data])
		.stream()
		.pipeThrough(new DecompressionStream("deflate-raw"));
	return new Uint8Array(await new Response(stream).arrayBuffer());
};

export const readZip = async (
	buf: ArrayBuffer,
	want: (name: string) => boolean = () => true,
): Promise<ZipFile[]> => {
	const view = new DataView(buf);
	const bytes = new Uint8Array(buf);
	const bad = () => new Error("Not a zip file");

	// Its end record: the last thing in it, but for a comment of up to 64 KB.
	let end = -1;
	for (
		let i = buf.byteLength - 22;
		i >= Math.max(0, buf.byteLength - 22 - 0xffff);
		i--
	) {
		if (view.getUint32(i, true) === END) {
			end = i;
			break;
		}
	}
	if (end < 0) {
		throw bad();
	}
	const count = view.getUint16(end + 10, true);
	let at = view.getUint32(end + 16, true);

	// Its list of files: each one's name, how it is packed, and where it is.
	const names = new TextDecoder();
	const files: ZipFile[] = [];
	for (let k = 0; k < count; k++) {
		if (at + 46 > buf.byteLength || view.getUint32(at, true) !== CENTRAL) {
			throw bad();
		}
		const flags = view.getUint16(at + 8, true);
		const method = view.getUint16(at + 10, true);
		const size = view.getUint32(at + 20, true);
		const nameLength = view.getUint16(at + 28, true);
		const local = view.getUint32(at + 42, true);
		const name = names.decode(bytes.subarray(at + 46, at + 46 + nameLength));
		at +=
			46 +
			nameLength +
			view.getUint16(at + 30, true) +
			view.getUint16(at + 32, true);

		if (
			name.endsWith("/") ||
			flags & 1 ||
			(method !== 0 && method !== 8) ||
			size === FULL ||
			local === FULL ||
			!want(name)
		) {
			continue;
		}
		if (local + 30 > buf.byteLength || view.getUint32(local, true) !== LOCAL) {
			throw bad();
		}
		const start =
			local +
			30 +
			view.getUint16(local + 26, true) +
			view.getUint16(local + 28, true);
		if (start + size > buf.byteLength) {
			throw bad();
		}
		const raw = bytes.slice(start, start + size);
		files.push({ name, data: method === 0 ? raw : await inflate(raw) });
	}
	return files;
};

import { DeviceFile } from "./deviceFile.ts";

// Up to this much is kept in memory till it's all there. More goes to the
// device's storage as it comes.
const MAX_MEMORY_BYTES = 32 * 1024 * 1024;

// Pieces of a file, however big, made into one.
export const piecesToFile = () => {
	let pieces: Uint8Array<ArrayBuffer>[] = [];
	let bytes = 0;
	let deviceFile: DeviceFile | undefined;
	let useMemory = false;

	const remove = async () => {
		pieces = [];
		await deviceFile?.remove();
	};

	return {
		async write(piece: Uint8Array<ArrayBuffer>) {
			if (deviceFile) {
				await deviceFile.write(piece);
				return;
			}

			pieces.push(piece);
			bytes += piece.length;
			if (bytes > MAX_MEMORY_BYTES && !useMemory) {
				try {
					deviceFile = await DeviceFile.create();
				} catch (error) {
					// (Private windows of some browsers, and browsers before 2022.)
					console.log("No file on the device", error);
					useMemory = true;
					return;
				}
				for (const before of pieces) {
					await deviceFile.write(before);
				}
				pieces = [];
			}
		},

		async finish(type: string): Promise<Blob> {
			if (deviceFile) {
				const file = await deviceFile.finish();
				return file.slice(0, file.size, type);
			}
			const blob = new Blob(pieces, { type });
			pieces = [];
			return blob;
		},

		// The file is only good until this.
		remove,
	};
};

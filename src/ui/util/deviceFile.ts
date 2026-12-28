import { isStorageFullError } from "../../common/storageRoom.ts";
import type { SaveFileMessage, SaveFileReply } from "../../saveFile/index.ts";

// FILES IN THE PAGE'S OWN STORAGE ON THE DEVICE, for ones too big to hold in
// memory: a league export on its way to the user's own files (only Chrome
// lets a page write straight to those), or a league file coming down from a
// URL. Each is there for as long as the page that made it.

const FOLDER = "files";

const lockName = (name: string) => `device-file-${name}`;

const deviceFolder = async () => {
	const root = await navigator.storage.getDirectory();
	return root.getDirectoryHandle(FOLDER);
};

// The files of pages that are gone.
export const removeOldDeviceFiles = async () => {
	try {
		if (!navigator.locks) {
			return;
		}
		const folder = await deviceFolder();
		for await (const name of folder.keys()) {
			await navigator.locks.request(
				lockName(name),
				{ ifAvailable: true },
				async (lock) => {
					if (lock) {
						await folder.removeEntry(name);
					}
				},
			);
		}
	} catch {
		// (No files yet, or no such storage in this browser or window.)
	}
};

// Pieces go to the worker this big at least
const PIECE_BYTES = 1024 * 1024;

export class DeviceFile {
	private name = crypto.randomUUID();
	private worker: Worker;
	private letGo: (() => void) | undefined;
	private piece = new Uint8Array(PIECE_BYTES);
	private filled = 0;

	private constructor() {
		this.worker = new Worker(
			__NODE_ENV === "production"
				? `/gen/saveFile-${window.bbgmVersion}.js`
				: "/gen/saveFile.js",
			{ type: "module" },
		);
	}

	// Throws if the browser has no such files.
	static async create() {
		if (!navigator.storage?.getDirectory) {
			throw new Error("No device files in this browser");
		}
		await removeOldDeviceFiles();

		const file = new DeviceFile();
		if (navigator.locks) {
			await new Promise<void>((resolve) => {
				void navigator.locks.request(lockName(file.name), () => {
					resolve();
					return new Promise<void>((letGo) => {
						file.letGo = letGo;
					});
				});
			});
		}
		try {
			await file.ask({ type: "open", folder: FOLDER, name: file.name });
		} catch (error) {
			await file.remove();
			throw error;
		}
		return file;
	}

	private ask(message: SaveFileMessage, transfer: ArrayBuffer[] = []) {
		return new Promise<void>((resolve, reject) => {
			this.worker.onmessage = ({ data }: MessageEvent<SaveFileReply>) => {
				if (data.error) {
					reject(
						isStorageFullError(data.error)
							? new Error(
									"There is not enough room left on this device for this file. Delete old leagues or free up space, then try again.",
								)
							: new Error(
									`The file could not be saved: ${data.error.message || data.error.name}`,
								),
					);
				} else {
					resolve();
				}
			};
			this.worker.onerror = (event) => {
				reject(
					new Error(`The file could not be saved: ${event.message ?? "error"}`),
				);
			};
			this.worker.postMessage(message, transfer);
		});
	}

	private async flush() {
		if (this.filled > 0) {
			const piece = this.piece.subarray(0, this.filled);
			this.piece = new Uint8Array(PIECE_BYTES);
			this.filled = 0;
			await this.ask({ type: "write", piece }, [piece.buffer]);
		}
	}

	async write(chunk: Uint8Array) {
		for (let i = 0; i < chunk.length;) {
			const part = chunk.subarray(i, i + PIECE_BYTES - this.filled);
			this.piece.set(part, this.filled);
			this.filled += part.length;
			i += part.length;
			if (this.filled === PIECE_BYTES) {
				await this.flush();
			}
		}
	}

	// All written: the file, read from the device as it's used.
	async finish(): Promise<File> {
		await this.flush();
		await this.ask({ type: "close" });
		this.worker.terminate();
		const handle = await (await deviceFolder()).getFileHandle(this.name);
		return handle.getFile();
	}

	async remove() {
		this.worker.terminate();
		try {
			await (await deviceFolder()).removeEntry(this.name);
		} catch {
			// (A worker can be a moment in letting go of it: when the next one is
			// made, then.)
		}
		this.letGo?.();
	}
}

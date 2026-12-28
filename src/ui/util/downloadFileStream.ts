import { downloadBlob } from "./downloadFile.ts";
import { piecesToFile } from "./piecesToFile.ts";

// Only one download is kept, for its link: the next one lets go of the one
// before.
let letGoOfLast: (() => Promise<void>) | undefined;

const pieceByPiece = (
	filename: string,
	type: string,
	onDownload: ((url: string) => void) | undefined,
) => {
	const pieces = piecesToFile();

	return new WritableStream<Uint8Array<ArrayBuffer>>({
		async start() {
			await letGoOfLast?.();
			letGoOfLast = undefined;
		},
		write: pieces.write,
		async close() {
			const { url, letGo } = downloadBlob(filename, await pieces.finish(type));
			letGoOfLast = async () => {
				letGo();
				await pieces.remove();
			};
			onDownload?.(url);
		},
		abort: pieces.remove,
	});
};

// Where a download goes as it's made: in Chrome a file the user picks, if
// `pick`, otherwise wherever the browser puts its downloads.
const downloadFileStream = async (
	filename: string,
	{
		gzip,
		onDownload,
		pick,
	}: {
		gzip: boolean;
		// The browser has been handed the file: its link, to ask again
		onDownload?: (url: string) => void;
		pick: boolean;
	},
): Promise<WritableStream<Uint8Array<ArrayBuffer>>> => {
	const type = gzip ? "application/gzip" : "application/json";

	if (pick && window.showSaveFilePicker) {
		try {
			const fileHandle = await window.showSaveFilePicker({
				suggestedName: filename,
				types: [
					gzip
						? {
								description: "Gzip Files",
								accept: {
									[type]: [".gz"],
								},
							}
						: {
								description: "JSON Files",
								accept: {
									[type]: [".json"],
								},
							},
				],
			});

			return await fileHandle.createWritable();
		} catch (error) {
			// The user cancelled the save dialog - respect that, don't download.
			if ((error as Error)?.name === "AbortError") {
				throw error;
			}
			// Some environments (sandboxed/flatpak Chrome, certain filesystems)
			// throw NoModificationAllowedError from createWritable. Rather than
			// fail the whole export, fall back to a normal download.
			console.warn(
				"File System Access API save failed, falling back to a normal download",
				error,
			);
		}
	}

	return pieceByPiece(filename, type, onDownload);
};

export default downloadFileStream;

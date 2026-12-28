import { fileStream } from "../../../common/fileStream.ts";
import { toUIWithoutWaiting } from "../../util/index.ts";
import type { Conditions } from "../../../common/types.ts";

const GZIP_HEADER = [0x1f, 0x8b, 0x08];

// The stream could either be text, or gzipped text. This will unzip only if necessary, otherwise it just passes the stream through.
export const decompressStreamIfNecessary = async (
	inputStream: ReadableStream<Uint8Array>,
): Promise<ReadableStream<Uint8Array>> => {
	// Look at the first 3 bytes, for the gzip header
	const reader = inputStream.getReader();
	const seen: Uint8Array[] = [];
	const start: number[] = [];
	while (start.length < GZIP_HEADER.length) {
		const { done, value } = await reader.read();
		if (done) {
			break;
		}
		seen.push(value);
		start.push(...value.subarray(0, GZIP_HEADER.length - start.length));
	}
	const gzipped = GZIP_HEADER.every((byte, i) => start[i] === byte);

	// The same stream again, with what was already read of it
	const stream = new ReadableStream<Uint8Array>(
		{
			async pull(controller) {
				const first = seen.shift();
				if (first) {
					controller.enqueue(first);
					return;
				}
				const { done, value } = await reader.read();
				if (done) {
					controller.close();
				} else {
					controller.enqueue(value);
				}
			},
			cancel(reason) {
				return reader.cancel(reason);
			},
		},
		{ highWaterMark: 0 },
	);

	if (!gzipped) {
		return stream;
	}

	if (typeof DecompressionStream === "undefined") {
		throw new Error(
			"Your browser does not support .gz league files. Either upgrade your browser or manually decompress the file to a plain .json file before importing.",
		);
	}
	return stream.pipeThrough(new DecompressionStream("gzip") as any);
};

export const emitProgressStream = (
	leagueCreationID: string | undefined,
	sizeInBytes: number | undefined,
	conditions: Conditions,
) => {
	const doIt =
		leagueCreationID !== undefined &&
		sizeInBytes !== undefined &&
		!Number.isNaN(sizeInBytes);

	let lastPercentEmitted = 0;
	let sizeSoFar = 0;
	return new TransformStream<Uint8Array, Uint8Array>({
		start() {
			toUIWithoutWaiting(
				"updateLocal",
				[
					{
						leagueCreationPercent: doIt
							? {
									id: leagueCreationID,
									percent: 0,
								}
							: undefined,
					},
				],
				conditions,
			);
		},
		transform(chunk, controller) {
			controller.enqueue(chunk);
			if (doIt) {
				sizeSoFar += chunk.length;
				const percent = Math.round((sizeSoFar / sizeInBytes) * 100);

				if (percent > lastPercentEmitted) {
					toUIWithoutWaiting(
						"updateLocal",
						[
							{
								leagueCreationPercent: {
									id: leagueCreationID,
									percent,
								},
							},
						],
						conditions,
					);
					lastPercentEmitted = percent;
				}
			}
		},
	});
};

// A league file's text, unzipped, a piece at a time (leagueFileRows), however
// big the file, with its progress shown as it's read.
export const leagueFileStream = (
	file: Blob,
	leagueCreationID: string | undefined,
	conditions: Conditions,
) =>
	decompressStreamIfNecessary(
		fileStream(file).pipeThrough(
			emitProgressStream(leagueCreationID, file.size, conditions),
		),
	);

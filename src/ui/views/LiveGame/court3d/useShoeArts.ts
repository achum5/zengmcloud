import { useEffect, useState } from "react";
import { toWorker } from "../../../util/toWorker.ts";
import { loadKitPicture } from "./kitArt.ts";
import {
	onShoeArt,
	setShoeArtLoader,
	shoeArtFromPixels,
	type ShoeArt,
} from "./shoeArt.ts";

const PIC = "pic:";

// A shoe's picture loaded on the page (see shoeArt.ts): a link as it is, a
// picture kept in the league looked up first.
const fromPicture = (img: HTMLImageElement): ShoeArt | undefined => {
	const cv = document.createElement("canvas");
	cv.width = img.naturalWidth || img.width;
	cv.height = img.naturalHeight || img.height;
	const g = cv.getContext("2d", { willReadFrequently: true });
	if (!g || cv.width === 0 || cv.height === 0) {
		return undefined;
	}
	g.drawImage(img, 0, 0);
	// (A picture from a host that won't let it be read back throws.)
	const pixels = g.getImageData(0, 0, cv.width, cv.height).data;
	return shoeArtFromPixels(
		pixels,
		cv.width,
		cv.height,
		(x, y, w, h, toW, toH) => {
			const small = document.createElement("canvas");
			small.width = toW;
			small.height = toH;
			const s = small.getContext("2d", { willReadFrequently: true })!;
			s.imageSmoothingQuality = "high";
			s.drawImage(cv, x, y, w, h, 0, 0, toW, toH);
			return s.getImageData(0, 0, toW, toH).data;
		},
	);
};

setShoeArtLoader(async (name) => {
	let url: string | undefined = name;
	if (name.startsWith(PIC)) {
		const id = name.slice(PIC.length);
		url = (await toWorker("main", "getJerseySkins", [id]))?.[id];
	}
	return url === undefined ? undefined : fromPicture(await loadKitPicture(url));
});

// A count that goes up each time a shoe's picture comes in, so whatever
// dresses players with them can dress them again.
export const useShoeArts = (): number => {
	const [version, setVersion] = useState(0);
	useEffect(
		() =>
			onShoeArt(() => {
				setVersion((v) => v + 1);
			}),
		[],
	);
	return version;
};

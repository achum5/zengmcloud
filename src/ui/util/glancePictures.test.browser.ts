import { generate } from "facesjs";
import { assert, test } from "vitest";
import { GLANCE_PICTURE_SIZE } from "../../common/glancePictures.ts";
import { drawGlancePictures } from "./glancePictures.ts";

// The league glance's pictures as a page draws them: PNGs of the size asked,
// with the picture in them.

const pixels = async (png: ArrayBuffer) => {
	const bitmap = await createImageBitmap(
		new Blob([png], { type: "image/png" }),
	);
	const canvas = new OffscreenCanvas(bitmap.width, bitmap.height);
	const ctx = canvas.getContext("2d")!;
	ctx.drawImage(bitmap, 0, 0);
	return {
		width: bitmap.width,
		height: bitmap.height,
		at: (x: number, y: number) => [...ctx.getImageData(x, y, 1, 1).data],
		opaque: () => {
			const data = ctx.getImageData(0, 0, bitmap.width, bitmap.height).data;
			let n = 0;
			for (let i = 3; i < data.length; i += 4) {
				if (data[i]! > 0) {
					n += 1;
				}
			}
			return n / (data.length / 4);
		},
	};
};

test("a face and a logo, as PNGs", async () => {
	const logo = `data:image/svg+xml,${encodeURIComponent(
		'<svg xmlns="http://www.w3.org/2000/svg" width="100" height="100"><circle cx="50" cy="50" r="50" fill="#ff0000"/></svg>',
	)}`;
	const drawn = await drawGlancePictures([
		{
			kind: "face",
			name: "face-0000000000000001.png",
			face: generate(),
			colors: ["#007a33", "#ffffff", "#ba9653"],
			jersey: "jersey",
			tid: 0,
			season: 2027,
		},
		{ kind: "logo", name: "logo-0000000000000002.png", url: logo },
		// (Nothing there: left out.)
		{
			kind: "photo",
			name: "photo-0000000000000003.png",
			url: "/no/such/picture.png",
		},
	]);
	assert.deepStrictEqual(
		drawn.map((picture) => picture.name),
		["face-0000000000000001.png", "logo-0000000000000002.png"],
	);

	const face = await pixels(drawn[0]!.png);
	assert.deepStrictEqual(
		[face.width, face.height],
		[...GLANCE_PICTURE_SIZE.portrait],
	);
	// (A head and shoulders, on nothing.)
	assert.isAbove(face.opaque(), 0.3);
	assert.isBelow(face.opaque(), 0.95);

	const circle = await pixels(drawn[1]!.png);
	assert.deepStrictEqual(
		[circle.width, circle.height],
		[...GLANCE_PICTURE_SIZE.logo],
	);
	assert.deepStrictEqual(circle.at(72, 72), [255, 0, 0, 255]);
	assert.strictEqual(circle.at(1, 1)[3], 0);
});

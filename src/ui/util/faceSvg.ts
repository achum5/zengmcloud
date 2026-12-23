import { display, type FaceConfig } from "facesjs";
import { parseUniform } from "../../common/uniform.ts";
import { stubbleShave, whiskerColor } from "../../common/stubbleShade.ts";
import { completeFace } from "../../common/faceSlots.ts";
import { registerUniformJersey } from "./uniformJersey.ts";

// HOW THE GAME DRAWS A FACE: what faces.js is told on top of the face itself
// (faceOverrides), for MyFace on every page, and the face as an SVG of its
// own (faceSvgString) for anything that needs it as a picture - the face
// converter's review sheets, the league glance's faces (glancePictures.ts).

const isChristmas = () => {
	const now = new Date();
	return now.getMonth() === 11 && now.getDate() === 25;
};

// What faces.js is told on top of the face itself: team colors, uniform,
// stubble tint. Shared with anything else that draws a face (the face
// converter's review sheets), so a face looks the same everywhere.
export const faceOverrides = (
	colors: [string, string, string],
	jersey: string,
	shave: string | undefined,
) => {
	let o;
	if (__SPORT === "baseball") {
		const [jerseyId, accessoryId] = jersey.split(":");
		o = {
			teamColors: colors,
			jersey: { id: jerseyId! },
			accessories: { id: accessoryId! } as { id: string },
		};
	} else {
		// A custom uniform travels inside the jersey string. Build its SVG,
		// register it into the faces.js table, and point the override at it -
		// from here on it is a preset like any other.
		const spec = parseUniform(jersey);
		o = {
			teamColors: colors,
			jersey: { id: spec ? registerUniformJersey(spec, colors) : jersey },
		} as {
			teamColors: [string, string, string];
			jersey: { id: string };
			accessories?: { id: string };
		};
	}

	if (isChristmas()) {
		o.accessories = { id: "santa-hat" };
	}
	if (shave !== undefined) {
		(o as any).head = { shave };
	}
	return o;
};

// The face as MyFace draws it, as an SVG document 400 by 600, drawn into a
// hidden box on the page - faces.js measures its parts as it draws, which
// needs them in the document. A copy goes in, since faces.js edits the face
// it is given (a hat swaps the hair). "" for a face that can't be drawn.
export const faceSvgString = (
	face: FaceConfig,
	colors: [string, string, string],
	jersey: string,
) => {
	const box = document.createElement("div");
	box.style.cssText =
		"position: absolute; left: -10000px; top: 0; width: 400px; height: 600px;";
	document.body.append(box);
	try {
		display(
			box,
			// (Every slot filled, as MyFace draws it.)
			structuredClone(completeFace(face)),
			faceOverrides(
				colors,
				jersey,
				stubbleShave(face.head?.shave, whiskerColor(face)),
			) as any,
		);
		const svg = box.querySelector("svg");
		if (!svg) {
			return "";
		}
		// (Its own size, so it draws as a picture at any size asked.)
		svg.setAttribute("width", "400");
		svg.setAttribute("height", "600");
		// Serialized as XML, so the svg keeps the namespace an image needs.
		return new XMLSerializer().serializeToString(svg);
	} catch {
		return "";
	} finally {
		box.remove();
	}
};

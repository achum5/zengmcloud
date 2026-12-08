import type { FaceConfig } from "facesjs";
import { useState } from "react";
import { MyFace } from "./MyFace.tsx";

const imgStyle = {
	maxHeight: "100%",
	maxWidth: "100%",
};

export const PlayerPicture = ({
	colors,
	face,
	imgURL,
	jersey,
	lazy,
	season,
	tid,
}: {
	colors?: [string, string, string];
	face?: FaceConfig;
	imgURL?: string;
	jersey?: string;
	lazy?: boolean;
	// The season it's drawn for, if not today's: its team's jersey then.
	season?: number;
	// The team whose look it's drawn in, where known (see MyFace).
	tid?: number;
}) => {
	// (A link that doesn't load - an old photo gone from wherever it was - and
	// he is drawn as his face, not as a broken picture.)
	const [failed, setFailed] = useState<string | undefined>();
	if (imgURL && (failed !== imgURL || !face)) {
		return (
			<img
				alt="Player"
				src={imgURL}
				style={imgStyle}
				onError={() => {
					setFailed(imgURL);
				}}
			/>
		);
	}

	if (face) {
		return (
			<MyFace
				colors={colors}
				face={face}
				jersey={jersey}
				lazy={lazy}
				season={season}
				tid={tid}
			/>
		);
	}

	return null;
};

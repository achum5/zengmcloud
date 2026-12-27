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
	// The season `colors` and `jersey` are his team's look in, and the team:
	// its real jersey then on him (see MyFace). Undefined: today's, or a look
	// no team has. Always said, so nobody is put in today's by leaving it out.
	season: number | undefined;
	tid: number | undefined;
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

import type { FaceConfig } from "facesjs";
import { useEffect, useState } from "react";
import { toWorker } from "../../../util/toWorker.ts";
import { useLocal } from "../../../util/local.ts";
import type { TeamDress } from "./figure.ts";
import GearPreview from "./GearPreview.tsx";

// A UNIFORM ON A MAN, turning slowly: a team's home or away uniform - drawn
// from a picture (a data URL), if there is one - with `wordmark` across his
// chest where the uniform has none of its own. A player as the game draws
// him (see GearPreview.tsx): his head with depth, from `face` - or, if none
// is given, a face of his own.
const KitPreview = ({
	dress,
	side,
	url,
	face,
	wordmark,
	width = 150,
	height = 240,
}: {
	dress: TeamDress;
	side: "home" | "away";
	url: string | undefined;
	face?: FaceConfig;
	wordmark: string;
	width?: number;
	height?: number;
}) => {
	const { season } = useLocal(["season"]);
	const [own, setOwn] = useState<FaceConfig>();
	useEffect(() => {
		if (face) {
			return;
		}
		let alive = true;
		void (async () => {
			try {
				const made = await toWorker("main", "generateFace", undefined);
				if (alive) {
					setOwn(made);
				}
			} catch {
				// (A plain head on him, then.)
			}
		})();
		return () => {
			alive = false;
		};
	}, [face]);
	return (
		<GearPreview
			pid={0}
			face={face ?? own}
			picks={undefined}
			dress={dress}
			kitUrl={url}
			side={side}
			wordmark={wordmark}
			jerseyNumber="23"
			lastName="PLAYER"
			hgt={undefined}
			weight={undefined}
			season={season || undefined}
			view="full"
			width={width}
			height={height}
		/>
	);
};

export default KitPreview;

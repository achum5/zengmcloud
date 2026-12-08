import type { CSSProperties } from "react";
import { type Backdrop, useLogoOnColor } from "../util/logoOnColor.ts";

export const TeamLogoInline = ({
	alt = "",
	className,
	imgURL,
	imgURLSmall,
	includePlaceholderIfNoLogo,
	on,
	size = 24,
	style,
}: {
	// Defaults to empty, for the common case where the team name is displayed next to the logo
	alt?: string;
	className?: string;
	imgURL?: string;
	imgURLSmall?: string;
	includePlaceholderIfNoLogo?: boolean;
	// What it sits on (a team's color, or a score bug's layers): a logo lost
	// on it shown with a keyline (see logoOnColor.ts).
	on?: string | Backdrop;
	size?: number;
	style?: CSSProperties;
}) => {
	const actualImgURL = useLogoOnColor(imgURLSmall ?? imgURL, on);
	if (!actualImgURL && !includePlaceholderIfNoLogo) {
		return null;
	}

	return (
		<div
			className={`d-flex align-items-center justify-content-center${
				className ? ` ${className}` : ""
			}`}
			style={{ height: size, width: size, ...style }}
		>
			{actualImgURL ? (
				<img className="mw-100 mh-100" src={actualImgURL} alt={alt} />
			) : null}
		</div>
	);
};

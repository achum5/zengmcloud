import type { ReactNode } from "react";
import { TeamLogoInline } from "./TeamLogoInline.tsx";

// A TEAM'S LOGO AND NAME, ONE LINK: they rise together (see hover.scss).
// Without a logo it's only words, underlined as any other.
export const LogoLink = ({
	children,
	href,
	imgURL,
	imgURLSmall,
	size,
}: {
	children: ReactNode;
	href: string;
	imgURL?: string;
	imgURLSmall?: string;
	size?: number;
}) =>
	imgURL || imgURLSmall ? (
		<a className="lift-link d-flex align-items-center gap-1" href={href}>
			<TeamLogoInline
				className="flex-shrink-0"
				imgURL={imgURL}
				imgURLSmall={imgURLSmall}
				size={size}
			/>
			<span>{children}</span>
		</a>
	) : (
		<a href={href}>{children}</a>
	);

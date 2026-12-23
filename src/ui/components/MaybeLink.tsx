import type { ReactNode } from "react";

// A link, or (linked false) just its words: for a page's own pieces shown in a
// link's quick look (see LinkPreview), where nothing is a link of its own.
export const MaybeLink = ({
	children,
	className,
	href,
	linked,
}: {
	children: ReactNode;
	className?: string;
	href: string;
	linked: boolean;
}) =>
	linked ? (
		<a className={className} href={href}>
			{children}
		</a>
	) : (
		<>{children}</>
	);

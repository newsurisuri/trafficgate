import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "여정 | 자유여행 계획",
  description: "일정, 이동, 예약 확인과 예산을 한곳에서 정리하는 여행 계획 도구",
  icons: {
    icon: "/favicon.svg",
    shortcut: "/favicon.svg",
  },
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="ko">
      <body className="antialiased">{children}</body>
    </html>
  );
}

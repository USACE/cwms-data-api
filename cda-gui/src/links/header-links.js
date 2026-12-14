import { getBasePath } from "../utils/base";

export default [
  {
    id: "home",
    text: "Home",
    href: "./",
  },
  {
    id: "swagger",
    text: "API Docs",
    href: "/swagger-ui",
    children: [
      {
        id: "swagger-ui",
        text: "Swagger UI",
        href: "./swagger-ui",
      },
      {
        id: "swagger-schema",
        text: "Swagger Docs Schema",
        href: `./${getBasePath()}/swagger-docs`,
        loader: () => {
          console.log("Hello. Am I redirecting?... or even called?");
          window.location.href = `./${getBasePath()}/swagger-docs}`;
          return null;
        },
      },
    ],
  },
  {
    id: "tools",
    text: "Tools",
    href: "./data-query",
    children: [
      {
        id: "data-query",
        text: "Data Query",
        href: "./data-query",
      },
      {
        id: "location-search",
        text: "Location Search",
        href: "./location-search",
      },
    ],
  },
  {
    id: "users",
    text: "Users",
    href: "./users",
    children: [
      {
        id: "user-management",
        text: "User Management",
        href: "./users",
      },
      {
        id: "user-lists",
        text: "User Lists",
        href: "./user-lists",
      },
      {
        id: "user-roles",
        text: "User Roles",
        href: "./user-roles",
      },
    ],
  },
  { id: "api-keys", text: "API Keys", href: "./api-keys", requiresAuth: true },
  {
    id: "help",
    text: "Help",
    href: "#",
    children: [
      {
        id: "read-the-docs",
        text: "User Documentation",
        href: "https://cwms-data-api.readthedocs.io/latest",
      },
      {
        id: "github-wiki",
        text: "Wiki",
        href: "https://github.com/USACE/cwms-data-api/wiki",
      },
      {
        id: "github-issues",
        text: "Report Issues",
        href: "https://github.com/USACE/cwms-data-api/issues",
      },
      {
        id: "regex",
        text: "Regular Expressions",
        href: "./regexp",
      },
      {
        id: "rsql",
        text: "Filter Expressions (RSQL)",
        href: "./filter-expressions",
      },
      {
        id: "times",
        text: "Timestamps (times)",
        href: "./timestamps",
      },
      {
        id: "legacy",
        text: "Legacy Formats",
        href: "./legacy-format",
      },
    ],
  },
  {
    id: "about",
    text: "About",
    href: "#",
    children: [
      {
        id: "github-devs",
        text: "CDA Developers",
        href: "https://github.com/USACE/cwms-data-api/graphs/contributors",
      },
      {
        id: "hec",
        text: "Hydrologic Engineering Center (HEC)",
        href: "https://www.hec.usace.army.mil/",
      },
    ],
  },
  {
    id: "client-libs",
    text: "Client Libraries",
    href: "#",
    children: [
      {
        id: "cwmsjs",
        text: "JavaScript/TypeScript",
        href: "https://hydrologicengineeringcenter.github.io/cwms-data-api-client-javascript/",
      },
      {
        id: "python",
        text: "Python",
        href: "https://github.com/HydrologicEngineeringCenter/cwms-python/tree/main",
      },
      {
        id: "java",
        text: "Java",
        href: "https://github.com/hydrologicengineeringcenter/cwms-data-api-client",
      },
    ],
  },
];

import React from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { AppShell } from "./components/shell/AppShell";

export function createWorkbenchQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        refetchOnWindowFocus: false,
        staleTime: 10_000,
      },
    },
  });
}

const defaultQueryClient = createWorkbenchQueryClient();

export const App: React.FC<{ queryClient?: QueryClient }> = ({ queryClient = defaultQueryClient }) => (
  <QueryClientProvider client={queryClient}>
    <AppShell />
  </QueryClientProvider>
);

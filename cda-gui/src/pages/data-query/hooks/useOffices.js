import { useQuery } from "@tanstack/react-query";
import { Configuration, OfficesApi } from "cwmsjs";
import { getBasePath } from "../../../utils/base";

const config = new Configuration({
  basePath: getBasePath(),
});
const officesApi = new OfficesApi(config);

export default function useOffices({ cacheDuration, props }) {
  const { data, isLoading, error } = useQuery({
    queryKey: ["offices"],
    queryFn: async () => officesApi.getOffices(),
    staleTime: cacheDuration,
    ...props,
  });

  return { data, isLoading, error };
}

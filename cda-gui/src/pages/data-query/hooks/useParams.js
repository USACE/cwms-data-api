import { useQuery } from "@tanstack/react-query";
import { Configuration, ParametersApi } from "cwmsjs";
import { getBasePath } from "../../../utils/base";

const config = new Configuration({
  basePath: getBasePath(),
});
const paramsApi = new ParametersApi(config);

export default function useParams({ office, cacheDuration, props }) {
  const { data, isLoading, error } = useQuery({
    queryKey: ["params", office],
    queryFn: async () => paramsApi.getParameters({ office }),
    staleTime: cacheDuration,
    ...props,
  });

  return { data, isLoading, error };
}

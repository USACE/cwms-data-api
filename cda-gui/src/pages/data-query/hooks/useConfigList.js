import { useQuery } from "@tanstack/react-query";
import { BlobApi, Configuration } from "cwmsjs";
import { getBasePath } from "../../../utils/base";

const config = new Configuration({
  basePath: getBasePath(),
});
const blobApi = new BlobApi(config);

export default function useConfigList({ cacheDuration, props, like }) {
  const { data, isLoading, error } = useQuery({
    queryKey: ["offices"],
    queryFn: async () =>
      blobApi.getBlobs({
        like,
      }),
    staleTime: cacheDuration,
    ...props,
  });

  return { data, isLoading, error };
}

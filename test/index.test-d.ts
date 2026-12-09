import { expectAssignable } from "tsd";
import { RedisOptions } from "iovalkey";
import { ValkeyCacheStoreOpts } from "..";

const clientOpts: RedisOptions = {}

expectAssignable<ValkeyCacheStoreOpts>({})

expectAssignable<ValkeyCacheStoreOpts>({
    clientOpts: {},
    maxSize: 0,
    tracking: true
})

expectAssignable<ValkeyCacheStoreOpts>({
    clientOpts: clientOpts,
    cacheErrorResponses: false,
    maxSize: 0,
    tracking: false
})

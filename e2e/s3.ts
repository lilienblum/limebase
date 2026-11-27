import { cloudSettings } from "./storage";
import { cloudStorageSuite } from "./storage-scenarios";

cloudStorageSuite(cloudSettings("Amazon S3"));

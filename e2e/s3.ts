import { s3Settings } from "./storage";
import { cloudStorageSuite } from "./storage-scenarios";

cloudStorageSuite(s3Settings());

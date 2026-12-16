import { provideHttpClient } from '@angular/common/http';
import { bootstrapApplication } from '@angular/platform-browser';
import { Studio } from './app/studio';

void bootstrapApplication(Studio, { providers: [provideHttpClient()] });

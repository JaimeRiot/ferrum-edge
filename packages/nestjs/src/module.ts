import {
  Controller,
  DynamicModule,
  Get,
  Inject,
  Module,
  ModuleMetadata,
  Optional,
} from "@nestjs/common";

export const FERRUM_EDGE_OPTIONS = "FERRUM_EDGE_OPTIONS";

export interface FerrumEdgeModuleOptions {
  serviceName?: string;
  enableHealthEndpoint?: boolean;
}

export interface FerrumEdgeAsyncOptions extends Pick<ModuleMetadata, "imports"> {
  useFactory: (
    ...args: any[]
  ) => Promise<FerrumEdgeModuleOptions> | FerrumEdgeModuleOptions;
  inject?: any[];
}

@Controller("_ferrum")
export class FerrumEdgeHealthController {
  constructor(
    @Optional()
    @Inject(FERRUM_EDGE_OPTIONS)
    private readonly options?: FerrumEdgeModuleOptions,
  ) {}

  @Get("nest-health")
  health() {
    return {
      status: "ok",
      service: this.options?.serviceName ?? "nestjs-upstream",
      timestamp: new Date().toISOString(),
    };
  }
}

@Module({})
export class FerrumEdgeModule {
  static forRoot(options: FerrumEdgeModuleOptions = {}): DynamicModule {
    const controllers =
      options.enableHealthEndpoint === false
        ? []
        : [FerrumEdgeHealthController];
    return {
      module: FerrumEdgeModule,
      global: true,
      controllers,
      providers: [
        {
          provide: FERRUM_EDGE_OPTIONS,
          useValue: options,
        },
      ],
      exports: [FERRUM_EDGE_OPTIONS],
    };
  }

  static forRootAsync(options: FerrumEdgeAsyncOptions): DynamicModule {
    return {
      module: FerrumEdgeModule,
      global: true,
      imports: options.imports ?? [],
      controllers: [FerrumEdgeHealthController],
      providers: [
        {
          provide: FERRUM_EDGE_OPTIONS,
          useFactory: options.useFactory,
          inject: options.inject ?? [],
        },
      ],
      exports: [FERRUM_EDGE_OPTIONS],
    };
  }
}

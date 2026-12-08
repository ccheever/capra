import {
  BooleanField,
  Entity,
  EntityConfiguration,
  EntityPrivacyPolicy,
  IntField,
  PrivacyPolicyRule,
  RuleEvaluationResult,
  StringField,
  UUIDField,
  ViewerContext,
  type EntityCompanionDefinition,
  type EntityCompanionProvider,
  type EntityPrivacyPolicyRuleEvaluationContext,
  type EntityQueryContext,
  type RuleEvaluationOutcome,
} from "@expo/entity";

export abstract class CapraViewerContext extends ViewerContext {
  isUser(): this is UserViewerContext {
    return this instanceof UserViewerContext;
  }
}

export class UserViewerContext extends CapraViewerContext {
  constructor(
    companionProvider: EntityCompanionProvider,
    public readonly userId: string,
  ) {
    super(companionProvider);
  }
}

export class AnonymousViewerContext extends CapraViewerContext {}

export interface ProjectFields {
  id: string;
  slug: string;
  ownerId: string;
  name: string;
  plan: string;
  isPublic: boolean;
}

class AllowIfProjectPublicRule extends PrivacyPolicyRule<
  ProjectFields,
  "id",
  CapraViewerContext,
  ProjectEntity
> {
  async evaluateAsync(
    _vc: CapraViewerContext,
    _qc: EntityQueryContext,
    _ec: EntityPrivacyPolicyRuleEvaluationContext<
      ProjectFields,
      "id",
      CapraViewerContext,
      ProjectEntity
    >,
    entity: ProjectEntity,
  ): Promise<RuleEvaluationOutcome> {
    return entity.getField("isPublic")
      ? RuleEvaluationResult.ALLOW
      : RuleEvaluationResult.SKIP;
  }
}

class AllowIfProjectOwnerRule extends PrivacyPolicyRule<
  ProjectFields,
  "id",
  CapraViewerContext,
  ProjectEntity
> {
  async evaluateAsync(
    vc: CapraViewerContext,
    _qc: EntityQueryContext,
    _ec: EntityPrivacyPolicyRuleEvaluationContext<
      ProjectFields,
      "id",
      CapraViewerContext,
      ProjectEntity
    >,
    entity: ProjectEntity,
  ): Promise<RuleEvaluationOutcome> {
    if (vc.isUser() && vc.userId === entity.getField("ownerId")) {
      return RuleEvaluationResult.ALLOW;
    }
    return RuleEvaluationResult.SKIP;
  }
}

export class ProjectPrivacyPolicy extends EntityPrivacyPolicy<
  ProjectFields,
  "id",
  CapraViewerContext,
  ProjectEntity
> {
  protected override readonly readRules = [
    new AllowIfProjectPublicRule(),
    new AllowIfProjectOwnerRule(),
  ];
  protected override readonly createRules = [new AllowIfProjectOwnerRule()];
  protected override readonly updateRules = [new AllowIfProjectOwnerRule()];
  protected override readonly deleteRules = [new AllowIfProjectOwnerRule()];
}

const projectConfiguration = new EntityConfiguration<ProjectFields, "id">({
  idField: "id",
  tableName: "projects",
  schema: {
    id: new UUIDField({ columnName: "id", cache: true }),
    slug: new StringField({ columnName: "slug", cache: true }),
    ownerId: new UUIDField({ columnName: "owner_id" }),
    name: new StringField({ columnName: "name" }),
    plan: new StringField({ columnName: "plan" }),
    isPublic: new BooleanField({ columnName: "is_public" }),
  },
  databaseAdapterFlavor: "sqlite",
  cacheAdapterFlavor: "capra-cache",
});

export class ProjectEntity extends Entity<ProjectFields, "id", CapraViewerContext> {
  static defineCompanionDefinition(): EntityCompanionDefinition<
    ProjectFields,
    "id",
    CapraViewerContext,
    ProjectEntity,
    ProjectPrivacyPolicy
  > {
    return {
      entityClass: ProjectEntity,
      entityConfiguration: projectConfiguration,
      privacyPolicyClass: ProjectPrivacyPolicy,
    };
  }
}

export interface UpdateFields {
  id: string;
  projectId: string;
  channel: string;
  runtimeVersion: string;
  rolloutPct: number;
  message: string;
}

/**
 * Cross-entity async privacy rule: an update is readable iff the viewer can load its parent
 * `ProjectEntity` (automatically batched through `ProjectEntity`'s DataLoader!).
 */
class AllowIfCanReadParentProjectRule extends PrivacyPolicyRule<
  UpdateFields,
  "id",
  CapraViewerContext,
  UpdateEntity
> {
  async evaluateAsync(
    vc: CapraViewerContext,
    qc: EntityQueryContext,
    _ec: EntityPrivacyPolicyRuleEvaluationContext<
      UpdateFields,
      "id",
      CapraViewerContext,
      UpdateEntity
    >,
    entity: UpdateEntity,
  ): Promise<RuleEvaluationOutcome> {
    const projectResult = await ProjectEntity.loaderWithAuthorizationResults(vc, qc).loadByIDAsync(
      entity.getField("projectId"),
    );
    return projectResult.ok ? RuleEvaluationResult.ALLOW : RuleEvaluationResult.SKIP;
  }
}

class AllowIfParentProjectOwnerRule extends PrivacyPolicyRule<
  UpdateFields,
  "id",
  CapraViewerContext,
  UpdateEntity
> {
  async evaluateAsync(
    vc: CapraViewerContext,
    qc: EntityQueryContext,
    _ec: EntityPrivacyPolicyRuleEvaluationContext<
      UpdateFields,
      "id",
      CapraViewerContext,
      UpdateEntity
    >,
    entity: UpdateEntity,
  ): Promise<RuleEvaluationOutcome> {
    if (!vc.isUser()) {
      return RuleEvaluationResult.SKIP;
    }
    const projectResult = await ProjectEntity.loaderWithAuthorizationResults(vc, qc).loadByIDAsync(
      entity.getField("projectId"),
    );
    if (projectResult.ok && projectResult.value.getField("ownerId") === vc.userId) {
      return RuleEvaluationResult.ALLOW;
    }
    return RuleEvaluationResult.SKIP;
  }
}

export class UpdatePrivacyPolicy extends EntityPrivacyPolicy<
  UpdateFields,
  "id",
  CapraViewerContext,
  UpdateEntity
> {
  protected override readonly readRules = [new AllowIfCanReadParentProjectRule()];
  protected override readonly createRules = [new AllowIfParentProjectOwnerRule()];
  protected override readonly updateRules = [new AllowIfParentProjectOwnerRule()];
  protected override readonly deleteRules = [new AllowIfParentProjectOwnerRule()];
}

const updateConfiguration = new EntityConfiguration<UpdateFields, "id">({
  idField: "id",
  tableName: "updates",
  schema: {
    id: new UUIDField({ columnName: "id", cache: true }),
    projectId: new UUIDField({ columnName: "project_id" }),
    channel: new StringField({ columnName: "channel" }),
    runtimeVersion: new StringField({ columnName: "runtime_version" }),
    rolloutPct: new IntField({ columnName: "rollout_pct" }),
    message: new StringField({ columnName: "message" }),
  },
  databaseAdapterFlavor: "sqlite",
  cacheAdapterFlavor: "capra-cache",
});

export class UpdateEntity extends Entity<UpdateFields, "id", CapraViewerContext> {
  static defineCompanionDefinition(): EntityCompanionDefinition<
    UpdateFields,
    "id",
    CapraViewerContext,
    UpdateEntity,
    UpdatePrivacyPolicy
  > {
    return {
      entityClass: UpdateEntity,
      entityConfiguration: updateConfiguration,
      privacyPolicyClass: UpdatePrivacyPolicy,
    };
  }
}

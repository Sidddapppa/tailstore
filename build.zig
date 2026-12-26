const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const libtailscale_dep = b.dependency("libtailscale", .{});
    const leopard_dep = b.dependency("leopard", .{});
    const mvzr_dep = b.dependency("mvzr", .{
        .target = target,
        .optimize = optimize,
    });
    const sqlite_dep = b.dependency("sqlite", .{
        .target = target,
        .optimize = optimize,
    });
    const zdt_dep = b.dependency("zdt", .{
        .target = target,
        .optimize = optimize,
    });

    const go_build = b.addSystemCommand(&.{
        "go", "build", "-buildmode=c-shared", "-o",
    });
    const libtailscale_so = go_build.addOutputFileArg("libtailscale.so");
    go_build.setCwd(libtailscale_dep.path("."));
    go_build.setEnvironmentVariable("CGO_ENABLED", "1");

    const testcontrol_build = b.addSystemCommand(&.{
        "go", "build", "-o",
    });
    const testcontrol_bin = testcontrol_build.addOutputFileArg("testcontrol");
    testcontrol_build.addFileArg(b.path("tools/testcontrol/main.go"));
    testcontrol_build.setCwd(libtailscale_dep.path("."));
    const install_testcontrol = b.addInstallBinFile(testcontrol_bin, "testcontrol");
    b.getInstallStep().dependOn(&install_testcontrol.step);

    const translate_c = b.addTranslateC(.{
        .root_source_file = libtailscale_dep.path("tailscale.h"),
        .target = target,
        .optimize = optimize,
    });
    const tailscale_mod = translate_c.createModule();

    const leopard_lib = b.addLibrary(.{
        .name = "leopard",
        .linkage = .static,
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
        }),
    });
    leopard_lib.root_module.addIncludePath(leopard_dep.path("."));
    leopard_lib.root_module.addCSourceFiles(.{
        .root = leopard_dep.path("."),
        .files = &.{
            "leopard.cpp",
            "leopard2.cpp",
            "Leopard2Backend.cpp",
            "Leopard2BackendScalar.cpp",
            "Leopard2CpuFeatures.cpp",
            "Leopard2Plan.cpp",
            "LeopardCommon.cpp",
            "LeopardFF8.cpp",
            "LeopardFF16.cpp",
        },
        .flags = &.{"-std=c++11"},
    });
    leopard_lib.root_module.link_libcpp = true;

    const leopard2_translate_c = b.addTranslateC(.{
        .root_source_file = leopard_dep.path("leopard2.h"),
        .target = target,
        .optimize = optimize,
    });
    const leopard2_mod = leopard2_translate_c.createModule();

    const exe = b.addExecutable(.{
        .name = "decentralized_nas",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailscale", .module = tailscale_mod },
                .{ .name = "leopard2", .module = leopard2_mod },
                .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
                .{ .name = "zdt", .module = zdt_dep.module("zdt") },
            },
        }),
    });

    exe.root_module.linkLibrary(leopard_lib);

    exe.root_module.addLibraryPath(libtailscale_so.dirname());
    exe.root_module.addRPath(libtailscale_so.dirname());
    exe.root_module.linkSystemLibrary("tailscale", .{});
    exe.root_module.link_libc = true;
    exe.step.dependOn(&go_build.step);

    b.installArtifact(exe);

    const run_step = b.step("run", "Run the app");

    const run_cmd = b.addRunArtifact(exe);
    run_step.dependOn(&run_cmd.step);

    run_cmd.step.dependOn(b.getInstallStep());

    run_cmd.addPassthruArgs();

    const shard_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/data/shard.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "leopard2", .module = leopard2_mod },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            },
        }),
    });
    shard_tests.root_module.linkLibrary(leopard_lib);
    shard_tests.root_module.link_libc = true;

    const run_shard_tests = b.addRunArtifact(shard_tests);
    run_shard_tests.has_side_effects = true;

    const store_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/data/store.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "leopard2", .module = leopard2_mod },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            },
        }),
    });
    store_tests.root_module.linkLibrary(leopard_lib);
    store_tests.root_module.link_libc = true;

    const run_store_tests = b.addRunArtifact(store_tests);
    run_store_tests.has_side_effects = true;

    const root_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/root.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailscale", .module = tailscale_mod },
                .{ .name = "leopard2", .module = leopard2_mod },
                .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            },
        }),
    });
    root_tests.root_module.linkLibrary(leopard_lib);
    root_tests.root_module.addLibraryPath(libtailscale_so.dirname());
    root_tests.root_module.addRPath(libtailscale_so.dirname());
    root_tests.root_module.linkSystemLibrary("tailscale", .{});
    root_tests.root_module.link_libc = true;
    root_tests.step.dependOn(&go_build.step);

    const run_root_tests = b.addRunArtifact(root_tests);
    run_root_tests.has_side_effects = true;

    const shard_split_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/data/shard_split.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "leopard2", .module = leopard2_mod },
            },
        }),
    });
    shard_split_tests.root_module.linkLibrary(leopard_lib);
    shard_split_tests.root_module.link_libc = true;

    const run_shard_split_tests = b.addRunArtifact(shard_split_tests);
    run_shard_split_tests.has_side_effects = true;

    const shard_split_test_step = b.step("test-shard-split", "Run shard_split unit tests");
    shard_split_test_step.dependOn(&run_shard_split_tests.step);

    const tailscale_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/net/tailscale.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailscale", .module = tailscale_mod },
                .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
            },
        }),
    });
    tailscale_tests.root_module.addLibraryPath(libtailscale_so.dirname());
    tailscale_tests.root_module.addRPath(libtailscale_so.dirname());
    tailscale_tests.root_module.linkSystemLibrary("tailscale", .{});
    tailscale_tests.root_module.link_libc = true;
    tailscale_tests.step.dependOn(&go_build.step);

    const run_tailscale_tests = b.addRunArtifact(tailscale_tests);
    run_tailscale_tests.has_side_effects = true;

    const tailscale_test_step = b.step("test-tailscale", "Run tailscale unit tests");
    tailscale_test_step.dependOn(&run_tailscale_tests.step);

    const client_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/root.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailscale", .module = tailscale_mod },
                .{ .name = "leopard2", .module = leopard2_mod },
                .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            },
        }),
        .filters = &.{"client:"},
    });
    client_tests.root_module.linkLibrary(leopard_lib);
    client_tests.root_module.addLibraryPath(libtailscale_so.dirname());
    client_tests.root_module.addRPath(libtailscale_so.dirname());
    client_tests.root_module.linkSystemLibrary("tailscale", .{});
    client_tests.root_module.link_libc = true;
    client_tests.step.dependOn(&go_build.step);

    const run_client_tests = b.addRunArtifact(client_tests);
    run_client_tests.has_side_effects = true;

    const client_test_step = b.step("test-client", "Run client unit tests");
    client_test_step.dependOn(&run_client_tests.step);

    const e2e_options = b.addOptions();
    e2e_options.addOption([]const u8, "testcontrol_bin", "zig-out/bin/testcontrol");
    e2e_options.addOption([]const u8, "node_bin", "zig-out/bin/decentralized_nas");

    const tailstore_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "tailscale", .module = tailscale_mod },
            .{ .name = "leopard2", .module = leopard2_mod },
            .{ .name = "mvzr", .module = mvzr_dep.module("mvzr") },
            .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
        },
    });
    tailstore_mod.linkLibrary(leopard_lib);
    tailstore_mod.addLibraryPath(libtailscale_so.dirname());
    tailstore_mod.addRPath(libtailscale_so.dirname());
    tailstore_mod.linkSystemLibrary("tailscale", .{});
    tailstore_mod.link_libc = true;

    const e2e_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/e2e.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "tailstore", .module = tailstore_mod },
                .{ .name = "sqlite", .module = sqlite_dep.module("sqlite") },
            },
        }),
    });
    e2e_tests.root_module.addOptions("e2e_config", e2e_options);
    e2e_tests.step.dependOn(&go_build.step);

    const run_e2e_tests = b.addRunArtifact(e2e_tests);
    run_e2e_tests.has_side_effects = true;
    run_e2e_tests.setCwd(b.path("."));
    run_e2e_tests.step.dependOn(b.getInstallStep());

    const e2e_test_step = b.step("test-e2e", "Run multi-process E2E integration tests against local testcontrol");
    e2e_test_step.dependOn(&run_e2e_tests.step);

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_shard_tests.step);
    test_step.dependOn(&run_store_tests.step);
    test_step.dependOn(&run_shard_split_tests.step);
    test_step.dependOn(&run_root_tests.step);
    test_step.dependOn(&run_tailscale_tests.step);
}

import { useEffect, useRef, useState, type ReactNode } from "react";
import {
  ArrowLeft,
  BookOpen,
  Cpu,
  Menu,
  PanelLeftClose,
  PanelLeftOpen,
  Server,
  Type,
  X,
} from "lucide-react";
import { useMobileRail } from "./focus";
import { FontSettings } from "./FontSettings";
import { SkillRepositorySetting } from "./SkillRepositorySetting";
import { WorkerAgentSettings } from "./WorkerAgentSettings";

/** Keep every editor mounted while switching categories, including uncontrolled font inputs. */
export function SettingsWorkspace({
  actions,
  refresh,
  onBack,
  children,
}: {
  actions: ReactNode;
  refresh: number;
  onBack: () => void;
  children: ReactNode;
}) {
  const sections = [
    { key: "models", name: "模型设置", icon: Cpu, panel: children },
    {
      key: "workers",
      name: "Worker 与编码后端",
      icon: Server,
      panel: (
        <div className="settings-scroll">
          <WorkerAgentSettings refresh={refresh} />
        </div>
      ),
    },
    {
      key: "repository",
      name: "Skill 仓库",
      icon: BookOpen,
      panel: <SkillRepositorySetting refresh={refresh} />,
    },
    { key: "fonts", name: "显示字体", icon: Type, panel: <FontSettings /> },
  ];
  const [selected, setSelected] = useState(0);
  const [collapsed, setCollapsed] = useState(false);
  const { nav, openNav, closeNav, rail } = useMobileRail();
  const heading = useRef<HTMLHeadingElement>(null);
  const activePanel = useRef<HTMLDivElement>(null);
  const toggleLabel = collapsed ? "展开设置侧栏" : "折叠设置侧栏";

  useEffect(() => {
    // Wait for the new title before focusing it. Closing the drawer already
    // restores focus here on mobile.
    if (document.activeElement !== heading.current) heading.current?.focus();
  }, [selected]);
  useEffect(() => closeNav(), [refresh, closeNav]);

  function select(index: number) {
    activePanel.current?.querySelector(".settings-scroll")?.scrollTo(0, 0);
    setSelected(index);
    if (nav) closeNav(heading.current);
    else if (selected === index) heading.current?.focus();
  }

  return (
    <div
      className={`settings-page detail-shell${collapsed ? " rail-collapsed" : ""}${nav ? " nav-open" : ""}`}
    >
      <aside
        id="settings-navigation"
        ref={rail}
        className="rail"
        aria-label="设置导航"
        role={nav ? "dialog" : undefined}
        aria-modal={nav || undefined}
      >
        <div className="rail-head">
          <button
            className="btn ghost back"
            aria-label="返回看板"
            title="返回看板"
            onClick={onBack}
          >
            <ArrowLeft />
          </button>
          {actions}
          <button
            className="btn rail-toggle"
            aria-label={toggleLabel}
            title={toggleLabel}
            onClick={() => setCollapsed(!collapsed)}
          >
            {collapsed ? <PanelLeftOpen /> : <PanelLeftClose />}
          </button>
          <button
            className="btn mobile-nav"
            aria-label="关闭设置导航"
            title="关闭设置导航"
            onClick={() => closeNav()}
          >
            <X />
          </button>
        </div>
        <nav className="rail-scroll" aria-label="设置分类">
          {sections.map(({ key, name, icon: Icon }, index) => (
            <button
              key={key}
              className={`flow-tab${selected === index ? " active" : ""}`}
              data-category={key}
              aria-current={selected === index ? "page" : undefined}
              onClick={() => select(index)}
            >
              <Icon />
              {name}
            </button>
          ))}
        </nav>
      </aside>
      <div className="mobile-shade" onClick={() => closeNav()} />
      <main className="detail" aria-label="设置" inert={nav}>
        <header className="detail-head">
          <div className="status-line">
            <button
              className="btn mobile-nav"
              aria-label="切换设置"
              title="切换设置"
              aria-controls="settings-navigation"
              aria-expanded={nav}
              onClick={({ currentTarget }) => openNav(currentTarget)}
            >
              <Menu />
            </button>
            <h1 ref={heading} tabIndex={-1}>
              设置 <span>/</span> <strong>{sections[selected].name}</strong>
            </h1>
          </div>
        </header>
        {sections.map(({ key, panel }, index) => (
          <div
            className="settings-panel"
            key={key}
            ref={selected === index ? activePanel : null}
            data-panel={key}
            hidden={index !== selected}
          >
            {panel}
          </div>
        ))}
      </main>
    </div>
  );
}
